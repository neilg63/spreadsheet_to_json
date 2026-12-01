//! What a row needs once its cells are converted and before it is laid out: columns
//! joined into one (`Combine`), and cells that are not of their column's type moved
//! aside (`Mismatch`).

use std::borrow::Cow;

use is_truthy::*;
use serde_json::{Number, Value};

use crate::data_set::ExtraValue;
use fuzzy_datetime::{fuzzy_to_time_string, TimeOptions};

use crate::reader::{
    extract_time_portion, guess_date_string, guess_datetime_string, parse_scientific,
    resolve_datetime_mode, simplify_datetime_string,
};
use crate::{Column, CombineMode, DateTimeMode, Format, RowOptionSet};

/// The number a text cell is from end to end, or `None`: a sign, digits, thousands
/// separators and one decimal mark, with a currency or percent sign at either end
/// looked past, or scientific notation. `"200-400"`, `"approx 300"` and `"12 kg"` are
/// not numbers here, though the lenient reading takes the first number from each.
pub(crate) fn strict_number(text: &str, decimal_comma: bool) -> Option<f64> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    if let Some(number) = parse_scientific(text, decimal_comma) {
        return Some(number);
    }
    let bare = text.trim_matches(|c: char| !c.is_alphanumeric() && c != ',' && c != '.' && c != '-' && c != '+');
    let (group, mark) = if decimal_comma { ('.', ',') } else { (',', '.') };
    let unsigned = bare.strip_prefix(['-', '+']).unwrap_or(bare);
    let (whole, fraction) = unsigned.split_once(mark).unwrap_or((unsigned, ""));
    let all_digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    // thousands separators only where they belong: 1,250,000 but not 1,2,3
    let mut groups = whole.split(group);
    let first = groups.next().unwrap_or("");
    let rest: Vec<&str> = groups.collect();
    let grouped_well = rest.is_empty()
        || (!first.is_empty() && first.len() <= 3 && rest.iter().all(|g| g.len() == 3));
    if !grouped_well || !all_digits(first) || !rest.iter().all(|g| all_digits(g)) || !all_digits(fraction) {
        return None;
    }
    if first.is_empty() && fraction.is_empty() {
        return None;
    }
    let sign = if bare.starts_with('-') { "-" } else { "" };
    format!("{}{}{}.{}", sign, first, rest.concat(), if fraction.is_empty() { "0" } else { fraction })
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite())
}

/// Whether a text cell is not of the type a strictly read column is cast to. An empty
/// cell is never a mismatch: it is just empty.
pub(crate) fn fails_strict(text: &str, format: &Format, decimal_comma: bool) -> bool {
    if text.trim().is_empty() {
        return false;
    }
    match format {
        Format::Integer | Format::Decimal(_) | Format::Float => strict_number(text, decimal_comma).is_none(),
        Format::Boolean => text.is_truthy_core(false).is_none() && strict_number(text, decimal_comma).is_none(),
        Format::Truthy => text.is_truthy_standard(false).is_none(),
        Format::TruthyCustom(rules) => text.is_truthy_custom(rules).is_none(),
        _ => false,
    }
}

fn number_value(number: f64) -> Value {
    if number.fract() == 0.0 && number.abs() < 9.0e15 {
        Value::Number(Number::from(number as i64))
    } else {
        Number::from_f64(number).map_or(Value::Null, Value::Number)
    }
}

/// Two numbers with a dash or "to" between them, as a pair: `200-400`, `200 – 400`,
/// `200 to 400`, `-5 to 5`, `1,000-2,000`. Anything else is not a range.
pub(crate) fn parse_range(text: &str, decimal_comma: bool) -> Option<(f64, f64)> {
    let text = text.trim();
    let pair = |low: &str, high: &str| Some((strict_number(low, decimal_comma)?, strict_number(high, decimal_comma)?));
    let lower = text.to_lowercase();
    if let Some(at) = lower.find(" to ") {
        if let Some(found) = pair(&text[..at], &text[at + 4..]) {
            return Some(found);
        }
    }
    for dash in ['–', '—', '−'] {
        if let Some((low, high)) = text.split_once(dash) {
            if let Some(found) = pair(low, high) {
                return Some(found);
            }
        }
    }
    // a hyphen that is not the first number's own minus sign
    text.char_indices()
        .skip(1)
        .filter(|(_, c)| *c == '-')
        .find_map(|(at, _)| pair(&text[..at], &text[at + 1..]))
}

fn as_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// The `YYYY-MM-DD` a converted cell holds, whether it is already an ISO date or
/// datetime, or still text as it was typed.
fn date_part(value: &Value) -> Option<String> {
    let text = value.as_str()?.trim();
    let bytes = text.as_bytes();
    let iso = bytes.len() >= 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[..10].iter().enumerate().all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit());
    if iso {
        return text.get(..10).map(str::to_string);
    }
    // a bare time is not a date, though the date guesser would make one of it
    if text.is_empty() || looks_like_time(text) {
        return None;
    }
    guess_date_string(text)
}

/// A time of day on its own: it has a colon, or is one with AM or PM after it, and has
/// none of the separators a date is written with.
fn looks_like_time(text: &str) -> bool {
    if text.contains(['/', '-', 'T']) {
        return false;
    }
    text.contains(':') || (text.contains(char::is_alphabetic) && clock_time(text).is_some())
}

/// A time of day as it is typed -- `17:45`, `9:5`, `11.47`, `0930`, `3pm`, `5:45 PM`,
/// `12.30 a.m.` -- as `HH:MM:SS`
fn clock_time(text: &str) -> Option<String> {
    fuzzy_to_time_string(text, TimeOptions::clock()).and_then(|time| time.get(..8).map(str::to_string))
}

/// The `HH:MM:SS` a converted cell holds: a time of day as it is typed, the time of a
/// date and time in one cell, or a number typed with a dot for the colon (`11.47`, or
/// `12.3` where the spreadsheet dropped the last zero). What is not a time of day, such
/// as `27:45` or `11.77`, gives `None`.
fn time_part(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => {
            let text = text.trim();
            if text.is_empty() {
                return None;
            }
            clock_time(text).or_else(|| {
                guess_datetime_string(text).and_then(|full| extract_time_portion(&full, false))
            })
        }
        Value::Number(number) => clock_time(&format!("{:.2}", number.as_f64()?)),
        _ => None,
    }
}

fn combine_datetime(cells: &[&Value], column: &Column, row_mode: DateTimeMode) -> Option<Value> {
    let (first, second) = (cells.first()?, cells.get(1));
    // the date may be in either column: it is the first unless only the second reads
    // as a date (the first being a time of day, or empty)
    let date_is_second = date_part(first).is_none() && second.is_some_and(|cell| date_part(cell).is_some());
    let (date_cell, time_cell) = if date_is_second { (second.copied(), Some(*first)) } else { (Some(*first), second.copied()) };
    let date = date_part(date_cell?)?;
    let time = time_cell.and_then(time_part).unwrap_or_else(|| "00:00:00".to_string());
    let full = format!("{}T{}.000Z", date, time);
    Some(Value::String(match resolve_datetime_mode(&column.format, column.datetime_mode, row_mode) {
        DateTimeMode::Simple => simplify_datetime_string(&full),
        DateTimeMode::DateOnly => date,
        DateTimeMode::TimeOnly => time,
        DateTimeMode::HmOnly => time[..5].to_string(),
        DateTimeMode::Full => full,
    }))
}

fn combine_text(cells: &[&Value], separator: &str, skip_empty: bool) -> Option<Value> {
    let pieces: Vec<String> = cells
        .iter()
        .map(|cell| as_text(cell))
        .filter(|piece| !skip_empty || !piece.trim().is_empty())
        .collect();
    if pieces.iter().all(|piece| piece.trim().is_empty()) {
        return None;
    }
    Some(Value::String(pieces.join(separator)))
}

/// Applies every column's `mismatch` and `combine` to a row of converted cells. The
/// cells come back unchanged, and unallocated, where no column has either. A mismatched
/// cell arrives as its own text (see `fails_strict`, applied as the cell is converted)
/// and leaves as the column's default or `null`, the text going into the extras.
pub(crate) fn apply_row_rules<'a>(values: &'a [Value], opts: &RowOptionSet) -> (Cow<'a, [Value]>, Vec<ExtraValue>) {
    let mut extras: Vec<ExtraValue> = vec![];
    if !opts.columns.iter().any(|c| c.combine.is_some() || c.mismatch.is_some()) {
        return (Cow::Borrowed(values), extras);
    }
    let mut cells = values.to_vec();
    for (at, column) in opts.columns.iter().enumerate() {
        let Some(mismatch) = column.mismatch.as_ref().filter(|_| column.reads_strictly()) else { continue };
        let Some(text) = cells.get(at).and_then(|cell| cell.as_str()).map(str::to_string) else { continue };
        cells[at] = column.default.clone().unwrap_or(Value::Null);
        if text.trim().is_empty() {
            continue;
        }
        let range = mismatch
            .range
            .as_ref()
            .and_then(|key| parse_range(&text, column.decimal_comma || opts.decimal_comma).map(|pair| (key, pair)));
        match (range, &mismatch.notes) {
            (Some((key, (low, high))), _) => {
                extras.push((at, key.clone(), Value::Array(vec![number_value(low), number_value(high)])));
            }
            (None, Some(key)) => extras.push((at, key.clone(), Value::String(text))),
            (None, None) => {}
        }
    }
    for (at, column) in opts.columns.iter().enumerate() {
        let Some(combine) = &column.combine else { continue };
        if at >= cells.len() {
            continue;
        }
        let joined = {
            let sources: Vec<&Value> =
                std::iter::once(at).chain(combine.indices().iter().copied()).filter_map(|i| cells.get(i)).collect();
            match &combine.mode {
                CombineMode::DateTime => combine_datetime(&sources, column, opts.datetime_mode),
                CombineMode::Text { separator, skip_empty } => combine_text(&sources, separator, *skip_empty),
            }
        };
        cells[at] = joined.or_else(|| column.default.clone()).unwrap_or(match column.format {
            Format::Text => Value::String(String::new()),
            _ => Value::Null,
        });
    }
    (Cow::Owned(cells), extras)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strict_number_takes_whole_numbers_only() {
        assert_eq!(strict_number("1200", false), Some(1200.0));
        assert_eq!(strict_number(" -3.5 ", false), Some(-3.5));
        assert_eq!(strict_number("1,250,000", false), Some(1250000.0));
        assert_eq!(strict_number("£1,999.99", false), Some(1999.99));
        assert_eq!(strict_number("45%", false), Some(45.0));
        assert_eq!(strict_number("1.5e3", false), Some(1500.0));
        assert_eq!(strict_number("1.250,5", true), Some(1250.5));
        for text in ["", "unknown", "200-400", "approx 300", "12 kg", "1.2.3", "1,2,3", "-", "inf", "NaN", "SKU001"] {
            assert_eq!(strict_number(text, false), None, "{text:?}");
        }
    }

    #[test]
    fn test_parse_range_reads_two_numbers_with_a_dash_or_to() {
        assert_eq!(parse_range("200-400", false), Some((200.0, 400.0)));
        assert_eq!(parse_range("200 – 400", false), Some((200.0, 400.0)));
        assert_eq!(parse_range("200 to 400", false), Some((200.0, 400.0)));
        assert_eq!(parse_range("-5 to 5", false), Some((-5.0, 5.0)));
        assert_eq!(parse_range("-5--2", false), Some((-5.0, -2.0)));
        assert_eq!(parse_range("1,000-2,000", false), Some((1000.0, 2000.0)));
        assert_eq!(parse_range("1.5-2.5", false), Some((1.5, 2.5)));
        for text in ["unknown", "200", "-200", "200-", "200-400-600", "about 200-400", "2026-07-19x"] {
            assert_eq!(parse_range(text, false), None, "{text:?}");
        }
    }

    use crate::filter::{ColumnMatch, FilterCondition, FilterMatch};
    use crate::{process_spreadsheet_direct, Combine, Mismatch, OptionSet};
    use indexmap::IndexMap;
    use serde_json::json;
    use std::str::FromStr;

    fn rows_of(filename: &str, content: &str, columns: Vec<Column>) -> Vec<IndexMap<String, Value>> {
        let path = std::env::temp_dir().join(filename);
        std::fs::write(&path, content).unwrap();
        let mut opts = OptionSet::new(&path.to_string_lossy());
        opts.rows.columns = columns;
        process_spreadsheet_direct(&opts).unwrap().to_vec()
    }

    fn column(source: &str, key: Option<&str>, format: Format) -> Column {
        Column::from_source_key_with_format(source, key, format, None, DateTimeMode::Full, false)
    }

    #[test]
    fn test_date_and_time_columns_combine_into_one_datetime() {
        let csv = "event,day,start\nLaunch,19/07/2026,2:30 PM\nReview,2026-07-20,09:15\nOpen day,21/07/2026,\nUndated,,10:00\n";
        let rows = rows_of(
            "combine_datetime.csv",
            csv,
            vec![column("day", Some("starts_at"), Format::Auto).set_combine(Combine::datetime("start"))],
        );
        assert_eq!(json!(rows[0]), json!({"event": "Launch", "starts_at": "2026-07-19T14:30:00.000Z"}));
        assert_eq!(rows[1]["starts_at"], json!("2026-07-20T09:15:00.000Z"));
        // a date with no time is midnight; a time with no date is no datetime at all
        assert_eq!(rows[2]["starts_at"], json!("2026-07-21T00:00:00.000Z"));
        assert_eq!(rows[3]["starts_at"], Value::Null);
        assert!(!rows[0].contains_key("start"), "the time column is not a field of its own");
    }

    #[test]
    fn test_csv_reads_custom_truthy_words_and_dots_before_a_decimal_comma() {
        let csv = "ok,price,count\noui,\"1.234,5\",1.234.567\nnon,\"3,5\",3.5\npeut-etre,\"2.000,00\",12\n";
        let rows = rows_of(
            "truthy_custom_and_decimal_comma.csv",
            csv,
            vec![
                column("ok", None, Format::truthy_custom("oui", "non")),
                column("price", None, Format::Float).set_decimal_comma(true),
                column("count", None, Format::Float).set_decimal_comma(true),
            ],
        );
        assert_eq!(json!(rows[0]), json!({"ok": true, "price": 1234.5, "count": 1234567}));
        // a lone dot with no comma is still a decimal point
        assert_eq!(json!(rows[1]), json!({"ok": false, "price": 3.5, "count": 3.5}));
        // a word that is neither is null
        assert_eq!(json!(rows[2]), json!({"ok": null, "price": 2000.0, "count": 12}));
    }

    #[test]
    fn test_a_time_joined_to_a_date_is_read_as_it_is_typed() {
        let csv = "event,day,start\n\
            a,19/07/2026,5:45 PM\n\
            b,19/07/2026,3pm\n\
            c,19/07/2026,12.30 a.m.\n\
            d,19/07/2026,12 noon\n\
            e,19/07/2026,11.47\n\
            f,19/07/2026,12.3\n\
            g,19/07/2026,9:5\n\
            h,19/07/2026,0930\n\
            i,19/07/2026,14:00pm\n\
            j,19/07/2026,27:45\n\
            k,19/07/2026,11.77\n";
        let rows = rows_of(
            "combine_datetime_typed.csv",
            csv,
            vec![column("day", Some("starts_at"), Format::DateTimeSimple).set_combine(Combine::datetime("start"))],
        );
        let at = |row: usize| rows[row]["starts_at"].as_str().unwrap_or("null").to_string();
        assert_eq!(at(0), "2026-07-19T17:45:00");
        assert_eq!(at(1), "2026-07-19T15:00:00");
        assert_eq!(at(2), "2026-07-19T00:30:00", "12.30 a.m. is half past midnight");
        assert_eq!(at(3), "2026-07-19T00:00:00", "words are not a time, so the date stands alone");
        assert_eq!(at(4), "2026-07-19T11:47:00", "a dot for the colon");
        assert_eq!(at(5), "2026-07-19T12:30:00", "12.30 with its last zero dropped");
        assert_eq!(at(6), "2026-07-19T09:05:00");
        assert_eq!(at(7), "2026-07-19T09:30:00");
        assert_eq!(at(8), "2026-07-19T14:00:00", "PM after a twenty-four-hour time changes nothing");
        // what is not a time of day leaves the date at midnight, not an impossible datetime
        assert_eq!(at(9), "2026-07-19T00:00:00");
        assert_eq!(at(10), "2026-07-19T00:00:00");
    }

    #[test]
    fn test_am_and_pm_times_join_to_a_date_from_either_side() {
        let csv = "event,start,day\nLaunch,5:45 PM,19/07/2026\nLate,12.30 a.m.,20/07/2026\n";
        let rows = rows_of(
            "combine_datetime_typed_swapped.csv",
            csv,
            vec![column("start", Some("starts_at"), Format::DateTimeSimple).set_combine(Combine::datetime("day"))],
        );
        assert_eq!(rows[0]["starts_at"], json!("2026-07-19T17:45:00"));
        assert_eq!(rows[1]["starts_at"], json!("2026-07-20T00:30:00"));
    }

    #[test]
    fn test_datetime_combine_follows_the_columns_format_and_may_sit_on_the_time_column() {
        let csv = "event,start,day\nLaunch,14:30,2026-07-19\nOpen day,,2026-07-21\n";
        let rows = rows_of(
            "combine_datetime_swapped.csv",
            csv,
            vec![column("start", Some("starts_at"), Format::DateTimeSimple)
                .set_combine(Combine::datetime("day").keep_sources(true))],
        );
        assert_eq!(rows[0]["starts_at"], json!("2026-07-19T14:30:00"));
        assert_eq!(rows[0]["day"], json!("2026-07-19"), "kept because keep_sources is set");
        assert_eq!(rows[1]["starts_at"], json!("2026-07-21T00:00:00"), "an empty time cell beside the date is midnight");
    }

    #[test]
    fn test_date_and_time_cells_of_a_workbook_combine() {
        use rust_xlsxwriter::{ExcelDateTime, Format as XlsxFormat, Workbook};

        let mut workbook = Workbook::new();
        let sheet = workbook.add_worksheet();
        for (at, title) in ["event", "day", "start"].iter().enumerate() {
            sheet.write_string(0, at as u16, *title).unwrap();
        }
        sheet.write_string(1, 0, "Launch").unwrap();
        let date = ExcelDateTime::from_ymd(2026, 7, 19).unwrap();
        sheet.write_datetime_with_format(1, 1, &date, &XlsxFormat::new().set_num_format("yyyy-mm-dd")).unwrap();
        let time = ExcelDateTime::from_hms(14, 30, 0).unwrap();
        sheet.write_datetime_with_format(1, 2, &time, &XlsxFormat::new().set_num_format("hh:mm")).unwrap();
        let path = std::env::temp_dir().join("combine_datetime.xlsx");
        workbook.save(&path).unwrap();

        let mut opts = OptionSet::new(&path.to_string_lossy());
        opts.rows.columns = vec![column("day", Some("starts_at"), Format::Auto).set_combine(Combine::datetime("start"))];
        let rows = process_spreadsheet_direct(&opts).unwrap().to_vec();
        assert_eq!(json!(rows[0]), json!({"event": "Launch", "starts_at": "2026-07-19T14:30:00.000Z"}));
    }

    #[test]
    fn test_text_columns_join_with_a_separator_leaving_out_empty_cells() {
        let csv = "first,middle,last,city\nAda,King,Lovelace,London\nAlan,,Turing,Wilmslow\n,,,Nowhere\n";
        let rows = rows_of(
            "combine_text.csv",
            csv,
            vec![column("first", Some("name"), Format::Text).set_combine(Combine::text(&["middle", "last"], " "))],
        );
        assert_eq!(json!(rows[0]), json!({"name": "Ada King Lovelace", "city": "London"}));
        assert_eq!(rows[1]["name"], json!("Alan Turing"));
        assert_eq!(rows[2]["name"], json!(""), "a text column with nothing to join is an empty string");
    }

    #[test]
    fn test_text_columns_may_keep_empty_cells_or_join_directly() {
        let csv = "area,number,ext\n020,7946,\n0161,4960,12\n";
        let keep = Combine::new(&["number", "ext"], CombineMode::Text { separator: "-".into(), skip_empty: false });
        let rows = rows_of("combine_text_keep.csv", csv, vec![column("area", Some("phone"), Format::Text).set_combine(keep)]);
        assert_eq!(rows[0]["phone"], json!("020-7946-"));
        let rows = rows_of(
            "combine_text_direct.csv",
            csv,
            vec![column("area", Some("phone"), Format::Text).set_combine(Combine::text(&["number"], ""))],
        );
        assert_eq!(json!(rows[1]), json!({"phone": "01614960", "ext": 12}));
    }

    #[test]
    fn test_csv_text_columns_and_leading_zeros_keep_what_was_written() {
        let csv = "area,number,code\n020,7946,007\n";
        let rows = rows_of("csv_text_zeros.csv", csv, vec![column("number", None, Format::Text), column("code", None, Format::Integer)]);
        assert_eq!(json!(rows[0]), json!({"area": "020", "number": "7946", "code": 7}));
    }

    #[test]
    fn test_a_cell_splits_into_named_parts() {
        let csv = "screen,size,owner\nA,1024x800,Ada King Lovelace\nB,640,Alan\nC,,\n";
        let rows = rows_of(
            "parts.csv",
            csv,
            vec![
                column("size", None, Format::from_str("int{width height}(x)").unwrap()),
                column("owner", None, Format::from_str("text{first,last}( )").unwrap()),
            ],
        );
        assert_eq!(rows[0]["size"], json!({"width": 1024, "height": 800}));
        // the last name takes the rest of the cell; a name with no piece is null
        assert_eq!(rows[0]["owner"], json!({"first": "Ada", "last": "King Lovelace"}));
        assert_eq!(rows[1]["size"], json!({"width": 640, "height": null}));
        assert_eq!(rows[1]["owner"], json!({"first": "Alan", "last": null}));
        assert_eq!(rows[2]["size"], Value::Null);
    }

    #[test]
    fn test_parts_format_parses_and_prints_and_auto_parts_sniff_numbers() {
        let format = Format::from_str("{w h}(x)").unwrap();
        assert_eq!(format.to_string(), "auto{w h}(x)");
        let rows = rows_of("parts_auto.csv", "ref,dims\nA,12.5xlarge\n", vec![column("dims", None, format)]);
        assert_eq!(rows[0]["dims"], json!({"w": 12.5, "h": "large"}));
        assert!(matches!(Format::from_str("float{lat lng}").unwrap(), Format::Parts(_, names, sep) if names.len() == 2 && &*sep == ","));
    }

    #[test]
    fn test_text_in_a_number_column_goes_to_a_notes_field_and_ranges_to_a_range_field() {
        let csv = "town,population\nAlford,2400\nBarton,unknown\nCalne,200-400\nDeal,\"1,250\"\nEly,\nFrome,about 900\n";
        let rows = rows_of(
            "mismatch.csv",
            csv,
            vec![column("population", Some("pop"), Format::Integer)
                .set_mismatch(Mismatch::notes("pop_notes").with_range("pop_range"))],
        );
        assert_eq!(json!(rows[0]), json!({"town": "Alford", "pop": 2400}));
        assert_eq!(json!(rows[1]), json!({"town": "Barton", "pop": null, "pop_notes": "unknown"}));
        assert_eq!(json!(rows[2]), json!({"town": "Calne", "pop": null, "pop_range": [200, 400]}));
        assert_eq!(json!(rows[3]), json!({"town": "Deal", "pop": 1250}));
        assert_eq!(json!(rows[4]), json!({"town": "Ely", "pop": null}));
        // lenient reading would have taken 900 from this
        assert_eq!(json!(rows[5]), json!({"town": "Frome", "pop": null, "pop_notes": "about 900"}));
    }

    #[test]
    fn test_without_a_range_field_a_range_is_a_note_and_a_default_fills_the_number() {
        let csv = "town,population\nCalne,200-400\n";
        let mut col = column("population", Some("pop"), Format::Integer).set_mismatch(Mismatch::notes("notes.pop"));
        col.default = Some(json!(0));
        let rows = rows_of("mismatch_default.csv", csv, vec![col]);
        assert_eq!(json!(rows[0]), json!({"town": "Calne", "pop": 0, "notes": {"pop": "200-400"}}));
    }

    #[test]
    fn test_text_in_a_workbook_number_column_is_set_aside_too() {
        use rust_xlsxwriter::Workbook;

        let mut workbook = Workbook::new();
        let sheet = workbook.add_worksheet();
        sheet.write_string(0, 0, "town").unwrap();
        sheet.write_string(0, 1, "population").unwrap();
        sheet.write_string(1, 0, "Alford").unwrap();
        sheet.write_number(1, 1, 2400).unwrap();
        sheet.write_string(2, 0, "Calne").unwrap();
        sheet.write_string(2, 1, "200 to 400").unwrap();
        sheet.write_string(3, 0, "Barton").unwrap();
        sheet.write_string(3, 1, "n/a").unwrap();
        let path = std::env::temp_dir().join("mismatch.xlsx");
        workbook.save(&path).unwrap();

        let mut opts = OptionSet::new(&path.to_string_lossy());
        opts.rows.columns = vec![column("population", Some("pop"), Format::Integer)
            .set_mismatch(Mismatch::notes("pop_notes").with_range("pop_range"))];
        let rows = process_spreadsheet_direct(&opts).unwrap().to_vec();
        assert_eq!(json!(rows[0]), json!({"town": "Alford", "pop": 2400}));
        assert_eq!(json!(rows[1]), json!({"town": "Calne", "pop": null, "pop_range": [200, 400]}));
        assert_eq!(json!(rows[2]), json!({"town": "Barton", "pop": null, "pop_notes": "n/a"}));
    }

    #[test]
    fn test_strict_reading_with_a_not_empty_rule_leaves_out_rows_without_a_valid_value() {
        let csv = "town,population\nAlford,2400\nBarton,unknown\nCalne,200-400\nEly,\nFrome,950\n";
        let path = std::env::temp_dir().join("strict_filter.csv");
        std::fs::write(&path, csv).unwrap();
        let mut opts = OptionSet::new(&path.to_string_lossy());
        opts.rows.columns = vec![column("population", Some("pop"), Format::Integer).set_mismatch(Mismatch::strict())];
        opts.rows.filter_rules = Some(FilterCondition::Match(ColumnMatch::new("pop", FilterMatch::NotEmpty)));
        let rows = process_spreadsheet_direct(&opts).unwrap().to_vec();
        assert_eq!(json!(rows), json!([{"town": "Alford", "pop": 2400}, {"town": "Frome", "pop": 950}]));
    }

    #[test]
    fn test_columns_read_combine_and_mismatch_from_json() {
        let col = Column::from_json(&json!({
            "source_key": "day", "key": "starts_at",
            "combine": {"with": "start", "mode": "datetime"}
        }));
        assert_eq!(col.combine, Some(Combine::datetime("start")));
        let col = Column::from_json(&json!({
            "source_key": "first", "key": "name", "format": "text",
            "combine": {"with": ["middle", "last"], "separator": ", ", "skip_empty": false, "keep_sources": true}
        }));
        let combine = col.combine.clone().unwrap();
        assert!(combine.keep_sources);
        assert_eq!(combine.mode, CombineMode::Text { separator: ", ".into(), skip_empty: false });
        assert_eq!(col.to_json()["combine"]["with"], json!(["middle", "last"]));
        let col = Column::from_json(&json!({
            "source_key": "population", "format": "integer",
            "mismatch": {"notes": "pop_notes", "range": "stats.pop_range"}
        }));
        assert_eq!(col.to_json()["mismatch"], json!({"notes": "pop_notes", "range": "stats.pop_range"}));
        assert!(Column::from_json(&json!({"format": "integer", "mismatch": true})).reads_strictly());
        assert!(!Column::from_json(&json!({"format": "text", "mismatch": true})).reads_strictly());
    }
}
