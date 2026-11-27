//! Opens workbooks, with a second attempt for OpenDocument spreadsheets that calamine
//! turns down because their `content.xml` is indented.
//!
//! Spreadsheet programs write `content.xml` with no gaps between its elements. Files made
//! by scripts (R's ODS writers among them, which many UK government tables come from) are
//! often pretty-printed instead, with a line break and spaces between one element and the
//! next. That is valid XML, but calamine's ODS reader takes any text between the cells of
//! a row as an error (`Mismatch { expected: "table-cell", .. }`) and refuses the file.
//!
//! When an `.ods` file fails to open, a copy is written to the temporary directory with
//! that whitespace taken out, in a plain uncompressed archive with `mimetype` first as the
//! format asks, and the copy is opened instead. Whitespace inside a cell's own
//! text is left alone. Files that open at the first attempt never come here.

use calamine::{open_workbook_auto, Sheets};
use quick_xml::events::Event;
use quick_xml::{Reader, Writer};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use zip::ZipArchive;

const CONTENT: &str = "content.xml";
const MIMETYPE: &str = "mimetype";
const ODS_MIMETYPE: &[u8] = b"application/vnd.oasis.opendocument.spreadsheet";

/// The largest `content.xml`, uncompressed, that is read into memory for a repair.
const MAX_CONTENT_BYTES: u64 = 256 * 1024 * 1024;
/// The other entries calamine looks at, copied into the repaired archive when present:
/// the manifest (which says whether the file is encrypted) and the document properties.
const CARRIED_OVER: [&str; 2] = ["META-INF/manifest.xml", "meta.xml"];
const MAX_CARRIED_BYTES: u64 = 16 * 1024 * 1024;

/// Opens a workbook of any supported format. An `.ods` file that cannot be opened as it
/// is gets one more try from a repaired copy.
pub(crate) fn open_workbook(path: &Path) -> Option<Sheets<BufReader<File>>> {
    if let Ok(workbook) = open_workbook_auto(path) {
        return Some(workbook);
    }
    let is_ods = path.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("ods"));
    if !is_ods {
        return None;
    }
    let copy = repaired_copy(path)?;
    // calamine reads an ODS workbook whole when it opens it, so the copy is done with
    // as soon as the call returns
    let workbook = open_workbook_auto(&copy).ok();
    let _ = fs::remove_file(&copy);
    workbook
}

/// Writes a repaired copy of the ODS file at `path` and returns where it is. None when
/// the file is not a readable ODS archive, or has nothing this repair would change.
fn repaired_copy(path: &Path) -> Option<PathBuf> {
    let mut archive = ZipArchive::new(BufReader::new(File::open(path).ok()?)).ok()?;
    let mut content = Vec::new();
    {
        let entry = archive.by_name(CONTENT).ok()?;
        if entry.size() > MAX_CONTENT_BYTES {
            return None;
        }
        entry.take(MAX_CONTENT_BYTES).read_to_end(&mut content).ok()?;
    }
    let cleaned = without_layout_whitespace(&content)?;

    let (copy, file) = temp_ods_file()?;
    let written = write_archive(&mut archive, &cleaned, file);
    if written.is_none() {
        let _ = fs::remove_file(&copy);
    }
    written.map(|_| copy)
}

/// A new archive holding what calamine reads from an ODS file: `mimetype` first, the
/// cleaned `content.xml`, and the manifest and document properties where the original
/// has them. Styles, thumbnails and anything else are left behind.
fn write_archive(archive: &mut ZipArchive<BufReader<File>>, content: &[u8], file: File) -> Option<()> {
    let mut out = StoredZip::new(file);
    out.add(MIMETYPE, ODS_MIMETYPE)?;
    out.add(CONTENT, content)?;
    for name in CARRIED_OVER {
        let Ok(entry) = archive.by_name(name) else { continue };
        if entry.size() > MAX_CARRIED_BYTES {
            continue;
        }
        let mut bytes = Vec::new();
        entry.take(MAX_CARRIED_BYTES).read_to_end(&mut bytes).ok()?;
        out.add(name, &bytes)?;
    }
    out.finish()
}

/// Writes a zip archive whose entries are stored as they are, uncompressed. The copy is
/// read once and deleted, so compressing it would only cost time, and the `zip` crate's
/// writer would bring its compressors into every program built on this library.
struct StoredZip<W: Write> {
    out: W,
    /// Bytes written so far, which is where the next entry starts.
    offset: u32,
    /// The central directory, built up as entries are added.
    directory: Vec<u8>,
    entries: u16,
}

impl<W: Write> StoredZip<W> {
    const VERSION: u16 = 20;
    /// 1 January 1980, the earliest date the format can hold.
    const DATE: u16 = 0x21;

    fn new(out: W) -> Self {
        Self { out, offset: 0, directory: Vec::new(), entries: 0 }
    }

    fn add(&mut self, name: &str, data: &[u8]) -> Option<()> {
        let size = u32::try_from(data.len()).ok()?;
        let name_len = u16::try_from(name.len()).ok()?;
        let crc = crc32fast::hash(data);
        // what the local header and the directory entry have in common: version needed,
        // flags, method (0 = stored), time, date, checksum, both sizes, name and extra lengths
        let mut shared = Vec::with_capacity(26);
        for field in [Self::VERSION, 0, 0, 0, Self::DATE] {
            shared.extend_from_slice(&field.to_le_bytes());
        }
        for field in [crc, size, size] {
            shared.extend_from_slice(&field.to_le_bytes());
        }
        shared.extend_from_slice(&name_len.to_le_bytes());
        shared.extend_from_slice(&0u16.to_le_bytes());

        self.out.write_all(&0x0403_4b50u32.to_le_bytes()).ok()?;
        self.out.write_all(&shared).ok()?;
        self.out.write_all(name.as_bytes()).ok()?;
        self.out.write_all(data).ok()?;

        self.directory.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        self.directory.extend_from_slice(&Self::VERSION.to_le_bytes());
        self.directory.extend_from_slice(&shared);
        // comment length, disk number, internal and external attributes
        self.directory.extend_from_slice(&[0u8; 10]);
        self.directory.extend_from_slice(&self.offset.to_le_bytes());
        self.directory.extend_from_slice(name.as_bytes());

        let written = 30u32.checked_add(u32::from(name_len))?.checked_add(size)?;
        self.offset = self.offset.checked_add(written)?;
        self.entries = self.entries.checked_add(1)?;
        Some(())
    }

    fn finish(mut self) -> Option<()> {
        let directory_size = u32::try_from(self.directory.len()).ok()?;
        self.out.write_all(&self.directory).ok()?;
        self.out.write_all(&0x0605_4b50u32.to_le_bytes()).ok()?;
        // this disk and the directory's disk
        self.out.write_all(&[0u8; 4]).ok()?;
        self.out.write_all(&self.entries.to_le_bytes()).ok()?;
        self.out.write_all(&self.entries.to_le_bytes()).ok()?;
        self.out.write_all(&directory_size.to_le_bytes()).ok()?;
        self.out.write_all(&self.offset.to_le_bytes()).ok()?;
        // no archive comment
        self.out.write_all(&[0u8; 2]).ok()?;
        self.out.flush().ok()
    }
}

/// `content.xml` without the whitespace that only lays the markup out: text made of
/// nothing but whitespace, anywhere outside a paragraph or heading. None when the
/// document cannot be parsed or holds no such text, so there is nothing to repair.
fn without_layout_whitespace(xml: &[u8]) -> Option<Vec<u8>> {
    // content.xml is UTF-8 in every ODS file a current program writes
    let mut reader = Reader::from_str(std::str::from_utf8(xml).ok()?);
    let mut writer = Writer::new(Vec::with_capacity(xml.len()));
    // how many paragraphs or headings enclose the current position: text within them
    // is a cell's own, spaces included
    let mut in_text = 0usize;
    let mut dropped = 0usize;
    loop {
        let event = reader.read_event().ok()?;
        match &event {
            Event::Eof => break,
            Event::Start(e) if holds_text(e.name().as_ref()) => in_text += 1,
            Event::End(e) if holds_text(e.name().as_ref()) => in_text = in_text.saturating_sub(1),
            Event::Text(text) if in_text == 0 && text.chars().all(|c| matches!(c, ' ' | '\t' | '\n' | '\r')) => {
                dropped += 1;
                continue;
            }
            _ => {}
        }
        writer.write_event(event).ok()?;
    }
    (dropped > 0).then(|| writer.into_inner())
}

/// Elements whose text content is what a cell shows.
fn holds_text(name: &str) -> bool {
    matches!(name, "text:p" | "text:h")
}

/// A new, empty `.ods` file in the temporary directory, under a name nothing else has.
fn temp_ods_file() -> Option<(PathBuf, File)> {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.subsec_nanos()).unwrap_or(0);
    for _ in 0..16 {
        let name = format!(
            "spreadsheet-to-json-{}-{nanos}-{}.ods",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        // create_new fails if the name is taken, so an existing file is never written over
        if let Ok(file) = OpenOptions::new().write(true).create_new(true).open(&path) {
            return Some((path, file));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use calamine::{Data, Reader as _};
    use zip::write::SimpleFileOptions;
    use zip::{CompressionMethod, ZipWriter};

    const SAMPLE_PATH: &str = "data/sample-data-2.ods";

    /// A copy of the sample workbook as a script might have written it: `content.xml`
    /// indented, `mimetype` compressed and not first, and a file the manifest never mentions.
    fn indented_copy(name: &str) -> PathBuf {
        let mut archive = ZipArchive::new(BufReader::new(File::open(SAMPLE_PATH).unwrap())).unwrap();
        let mut content = String::new();
        archive.by_name(CONTENT).unwrap().read_to_string(&mut content).unwrap();
        // a gap between elements, as a pretty-printer leaves, though not inside cell text
        let indented = content
            .replace("<table:table-cell", "\n          <table:table-cell")
            .replace("<table:table-row", "\n        <table:table-row")
            .replace("</table:table-row>", "\n        </table:table-row>");
        assert_ne!(indented, content);

        let path = std::env::temp_dir().join(format!("spreadsheet-to-json-test-{}-{name}.ods", std::process::id()));
        let mut out = ZipWriter::new(File::create(&path).unwrap());
        let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        out.start_file(CONTENT, deflated).unwrap();
        out.write_all(indented.as_bytes()).unwrap();
        out.start_file("temp_leftover.bin", deflated).unwrap();
        out.write_all(b"not in the manifest").unwrap();
        for index in 0..archive.len() {
            let entry = archive.by_index_raw(index).unwrap();
            if entry.is_dir() || entry.name().unwrap() == CONTENT {
                continue;
            }
            out.raw_copy_file(entry).unwrap();
        }
        out.finish().unwrap();
        path
    }

    fn all_cells(workbook: &mut Sheets<BufReader<File>>) -> Vec<(String, Vec<Vec<Data>>)> {
        workbook
            .sheet_names()
            .into_iter()
            .map(|name| {
                let rows = workbook.worksheet_range(&name).unwrap().rows().map(|row| row.to_vec()).collect();
                (name, rows)
            })
            .collect()
    }

    #[test]
    fn test_indented_ods_opens_with_the_same_cells_as_the_original() {
        let path = indented_copy("indented");
        assert!(open_workbook_auto(&path).is_err(), "calamine now reads indented ODS: this fallback can go");

        let mut repaired = open_workbook(&path).expect("the repaired copy should open");
        let mut original = open_workbook_auto(SAMPLE_PATH).unwrap();
        let cells = all_cells(&mut repaired);
        assert!(cells.iter().any(|(_, rows)| !rows.is_empty()));
        assert_eq!(cells, all_cells(&mut original));
        fs::remove_file(&path).unwrap();
    }

    #[test]
    fn test_whitespace_inside_cell_text_is_kept() {
        let xml = b"<table:table-row>\n  <table:table-cell><text:p>a <text:span>b</text:span> <text:span>c</text:span></text:p></table:table-cell>\n</table:table-row>";
        let cleaned = String::from_utf8(without_layout_whitespace(xml).unwrap()).unwrap();
        assert_eq!(
            cleaned,
            "<table:table-row><table:table-cell><text:p>a <text:span>b</text:span> <text:span>c</text:span></text:p></table:table-cell></table:table-row>"
        );
    }

    #[test]
    fn test_nothing_is_repaired_when_there_is_nothing_to_take_out() {
        assert_eq!(without_layout_whitespace(b"<a><b>x</b></a>"), None);
        assert_eq!(without_layout_whitespace(b"<a><b>x</a>"), None, "malformed XML is left to fail");
        // other formats, and files that are not archives at all, get no second attempt
        assert!(open_workbook(Path::new("data/no-such-file.ods")).is_none());
        assert!(open_workbook(Path::new("data/sample-data-1.csv")).is_none());
    }
}
