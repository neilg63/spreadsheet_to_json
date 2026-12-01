use std::{fs::File, io::BufReader};
use calamine::{Reader, Sheets};
use heck::ToSnakeCase;
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::{json, Value};

use crate::key_segment::{insert_key_segment, KeySegment};
use crate::{Column, OptionSet, PathData, ReadMode};


/// Core info about a spreadsheet with extension, matched worksheet name and index an all worksheet keys
#[derive(Debug, Clone)]
pub struct WorkbookInfo {
    pub filename: String,
    pub extension: String,
    pub selected: Option<Vec<String>>,
    pub sheets: Vec<String>,
}

impl WorkbookInfo {
    pub fn new(path_data: &PathData, selected: &[String], sheet_refs: &[String]) -> Self {
        WorkbookInfo {
            extension: path_data.extension(),
            filename: path_data.filename(), 
            selected: Some(selected.to_vec()),
            sheets: sheet_refs.to_vec(),
        }
    }

    pub fn simple(path_data: &PathData) -> Self {
        let sheet_name = "single";
        WorkbookInfo {
            extension: path_data.extension(),
            filename: path_data.filename(), 
            selected: None,
            sheets: vec![sheet_name.to_owned()],
        }
    }

    pub fn ext(&self) -> String {
        self.extension.to_owned()
    }

    pub fn name(&self) -> String {
        self.filename.to_owned()
    }

    pub fn sheet(&self, index: usize) -> (String, usize) {
      let sheet_name = self.sheets.get(index).unwrap_or(&"single".to_owned()).to_owned();
      (sheet_name, index)
    }

    pub fn sheets(&self) -> Vec<String> {
        self.sheets.clone()
    }
}


// Result set
#[derive(Debug, Clone)]
pub struct ResultSet {
    pub filename: String,
    pub extension: String,
    pub selected: Option<Vec<String>>,
    pub sheets: Vec<String>,
    pub keys: Vec<String>,
    pub num_rows: usize,
    pub data: SpreadData,
    pub out_ref: Option<String>,
    pub opts: OptionSet,
    /// 0-based index of the header row actually used, resolved at read time -- whether
    /// from an explicit `OptionSet.header_row` override or auto-detection. `None` when no
    /// row was captured as a header at all (`--omit-header`, or when auto-detection found
    /// no confident header in the sample) -- distinct from `opts.header_row`, which only
    /// ever reflects an explicit override and stays `None` whenever detection ran instead.
    pub header_row_index: Option<usize>,
    /// 0-based index of the first data row actually used, resolved at read time -- whether
    /// from an explicit `OptionSet.data_row_index` override or auto-detection. Always
    /// concrete: a file always starts reading data *somewhere*, unlike the header row.
    pub body_start_index: usize,
}

impl ResultSet {

  /// Instantiate with Core workbook info, header keys, data set and optional output reference.
  /// `header_row_index`/`body_start_index` are the *resolved* 0-based row indices actually
  /// used for this read -- see the field docs on `ResultSet` for why these differ from
  /// `opts.header_row`/`opts.data_row_index`.
  pub fn new(info: &WorkbookInfo, keys: &[String], data_set: DataSet, opts: &OptionSet, out_ref: Option<&str>, header_row_index: Option<usize>, body_start_index: usize) -> Self {
    let (num_rows, data) = match data_set {
      DataSet::WithRows(size, rows) => (size, rows),
      DataSet::Count(size) => (size, vec![])
    };
    ResultSet {
      extension: info.ext(),
      filename: info.name(),
      selected: info.selected.clone(),
      sheets: info.sheets(),
      keys: keys.to_vec(),
      num_rows,
      data: SpreadData::from_single(data),
      out_ref: out_ref.map(|s| s.to_string()),
      opts: opts.to_owned(),
      header_row_index,
      body_start_index,
    }
  }

  pub fn from_multiple(sheets: &[SheetDataSet], info: &WorkbookInfo, opts: &OptionSet) -> Self {
    let selected = None;
    let mut sheet_names = vec![];
    let filename = info.filename.clone();
    let extension = info.extension.clone();
    let mut keys: Vec<String> = vec![];
    let mut num_rows = 0;
    for (sheet_index, sheet) in sheets.iter().enumerate() {
      num_rows += sheet.num_rows;
      sheet_names.push(sheet.name());
      if sheet_index == 0 {
        keys = sheet.keys.clone();
      }
    }
    ResultSet {
      extension,
      filename,
      selected,
      sheets: sheet_names,
      keys,
      num_rows,
      data: SpreadData::Multiple(sheets.to_vec()),
      out_ref: None,
      opts: opts.to_owned(),
      // A single top-level header/body-start index doesn't represent multiple sheets,
      // each of which may resolve to a different row -- unlike ResultSet::new (used for
      // single-sheet reads), per-sheet resolved indices aren't tracked here yet.
      header_row_index: None,
      body_start_index: 0,
    }
  }


  pub fn multimode(&self) -> bool {
    matches!(self.data, SpreadData::Multiple(_))
  }

  /// Full result set as JSON with criteria, options and data in synchronous mode
  pub fn to_json(&self) -> Value {
    let mut result = json!({
      "name": self.filename,
      "extension": self.extension,
      "selected": self.selected.clone().unwrap_or(vec![]),
      "sheets": self.sheets,
      "num_rows": self.num_rows,
      "fields": self.keys,
      "multimode": self.multimode(),
      "data": self.data.to_json(),
      "opts": self.opts.to_json()
    });
    if let Some(out_ref_str) = self.out_ref.clone() {
      result["outref"] = json!(out_ref_str);
    }
    result
  }

   /// Full result set as CLI-friendly lines
   pub fn to_output_lines(&self, json_lines: bool) -> Vec<String> {
    let selected_names = self.selected.clone().unwrap_or(vec![]);
    let num_selected = selected_names.len();
    let plural = if num_selected > 1 {
      "s"
    } else {
      ""
    };
    let mut lines = vec![
      format!("name:{}", self.filename),
      format!("extension: {}", self.extension),
      
      format!("sheets: {}", self.sheets.join(", ")),
    ];
    if num_selected > 0 {
      lines.push(format!("selected sheet{}: {}", plural, selected_names.join(", ")));
    }
    lines.push(format!("row count: {}", self.num_rows));
    lines.push(format!("fields: {}", self.keys.join(",")));
    lines.push(format!("multimode: {}", self.multimode()));
    for opt_line in self.opts.to_lines() {
      lines.push(opt_line);
    }
    if let Some(out_ref_str) = self.out_ref.clone() {
      lines.push(format!("output reference: {}", out_ref_str));
    } else {
      let has_many_sheets = self.sheets.len() > 1;
      if !has_many_sheets || !self.multimode() {
        lines.push("data:".to_owned());
      }
      if json_lines {
        for sheet in &self.data.sheets() {
          if has_many_sheets {
            lines.push(format!("Sheet `{}` ({}):", sheet.name(), sheet.num_rows));
          }
          for item in &sheet.rows {
            lines.push(format!("{}", json!(item)));
          }
        }
      } else {
        if self.multimode() {
          for sheet in self.data.sheets() {
            lines.push(format!("Sheet `{}` ({}):", sheet.name(), sheet.num_rows));
            lines.push(format!("{}", json!(sheet)));
          }
        } else {
          lines.push(format!("{}", self.data.to_json()));
        }
      }
    }
    lines
  }

  /// Extract the vector of rows as Index Maps of JSON values
  /// Good for post-processing results
  pub fn to_vec(&self) -> Vec<IndexMap<String, Value>> {
    self.data.first_sheet().clone()
  }
  
  /// JSON object of row arrays only
  pub fn json_data(&self) -> Value {
    json!(self.data)
  }

  /// final output as vector of JSON-serializable array
  pub fn rows(&self) -> Vec<String> {
    let sheet = self.data.first_sheet();
    let mut lines = Vec::with_capacity(sheet.len());
    for row in &sheet {
      lines.push(json!(row).to_string());
    }
    lines
  }

}

#[derive(Debug, Clone, Serialize)]
pub struct SheetDataSet {
  pub sheet: (String, String),
  pub num_rows: usize,
  pub keys: Vec<String>,
  pub rows: Vec<IndexMap<String, Value>>
}

impl SheetDataSet {

  

  pub fn new(name: &str, keys: &[String], rows: &[IndexMap<String, Value>], total: usize) -> Self {
    Self {
      sheet: (name.to_string(), name.to_snake_case()),
      keys: keys.to_vec(),
      rows: rows.to_vec(),
      num_rows: total
    }
  }

  pub fn key(&self) -> String {
    self.sheet.1.clone()
  }

  pub fn name(&self) -> String {
    self.sheet.0.clone()
  }
}

#[derive(Debug, Clone, Serialize)]
pub enum SpreadData {
   Single(Vec<IndexMap<String, Value>>),
   Multiple(Vec<SheetDataSet>)
}

impl SpreadData {
  pub fn from_single(rows: Vec<IndexMap<String, Value>>) -> Self {
    SpreadData::Single(rows)
  }

  pub fn from_multiple(sheet_data: &[SheetDataSet]) -> Self {
    SpreadData::Multiple(sheet_data.to_owned())
  }

  pub fn first_sheet(&self) -> Vec<IndexMap<String, Value>> {
    match self {
      SpreadData::Single(rows) => rows.to_owned(),
      SpreadData::Multiple(sheets) => {
        if let Some(sheet) = sheets.first() {
          sheet.rows.to_owned()
        } else {
          vec![]
        }
      }
    }
  }

  // Only for preview multiple mode
  pub fn sheets(&self) -> Vec<SheetDataSet> {
    match self {
      SpreadData::Single(_) => vec![],
      SpreadData::Multiple(sheets) => sheets.to_owned()
    }
  }

  pub fn to_json(&self) -> Value {
    match self {
      SpreadData::Single(sheet) => json!(sheet),
      SpreadData::Multiple(sheet_map) => json!(sheet_map)
    }
  }
}


#[derive(Debug, Clone, Serialize)]
pub enum DataSet {
   WithRows(usize, Vec<IndexMap<String, Value>>),
   Count(usize) 
}

impl DataSet {
  pub fn from_count_and_rows(count: usize, rows: Vec<IndexMap<String, Value>>, opts: &OptionSet) -> Self {
    match opts.read_mode() {
      ReadMode::Sync | ReadMode::PreviewMultiple => DataSet::WithRows(count, rows),
      ReadMode::Async => DataSet::Count(count),
    }
  }
}


/// Builds a row's output map. A column with no `key` (or a plain `KeySegment::Simple`)
/// inserts flatly under `headers[sub_index]`, exactly as before this function supported
/// nesting at all. A column with a nested `key` (`Object`/`Array`/`InnerObject`) walks
/// that path instead, via `insert_key_segment` -- see `key_segment.rs`. `columns` is
/// optional so existing callers that only ever built flat rows (no nested mapping in
/// play) don't need to thread a `&[Column]` through just to get today's behavior.
/// A column is left out of the row where its `empty_output` says so; one on
/// `EmptyOutput::Auto` is always written here, the row-wide option being a separate pass.
pub fn to_index_map(row: &[serde_json::Value], headers: &[String], columns: Option<&[Column]>) -> IndexMap<String, Value> {
    build_index_map(row, headers, columns, Some(false))
}

/// `omit`: `None` writes every column; `Some(rowwide)` lets each column leave itself out,
/// those on `Auto` doing so for a blank value only where `rowwide` is set.
fn build_index_map(row: &[serde_json::Value], headers: &[String], columns: Option<&[Column]>, omit: Option<bool>) -> IndexMap<String, Value> {
    build_index_map_with(row, headers, columns, omit, &[])
}

/// A value a column adds to the row beside its own: the column's position, where the
/// value goes, and the value. See `Mismatch`.
pub(crate) type ExtraValue = (usize, KeySegment, Value);

/// `build_index_map`, each of `extras` being placed straight after its column's own value.
pub(crate) fn build_index_map_with(row: &[serde_json::Value], headers: &[String], columns: Option<&[Column]>, omit: Option<bool>, extras: &[ExtraValue]) -> IndexMap<String, Value> {
    let mut hm: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
    for (sub_index, hk) in headers.iter().enumerate() {
        if let Some(cell) = row.get(sub_index) {
            let column = columns.and_then(|cols| cols.get(sub_index));
            // left out before it is placed, so a nested object or list that would have
            // held only this value is never started
            let left_out = omit.is_some_and(|rowwide| {
                let blank = cell.is_null() || cell.as_str().is_some_and(str::is_empty);
                column.map_or(rowwide && blank, |c| c.leaves_out(cell, rowwide))
            });
            if !left_out {
                match column.and_then(|c| c.key.as_ref()) {
                    Some(key_segment) => insert_key_segment(&mut hm, key_segment, cell.to_owned()),
                    None => {
                        hm.insert(hk.to_owned(), cell.to_owned());
                    }
                }
            }
            for (_, key_segment, value) in extras.iter().filter(|(at, _, _)| *at == sub_index) {
                insert_key_segment(&mut hm, key_segment, value.to_owned());
            }
        }
    }
    hm.into_iter().collect()
}

/// Drops every key whose cell was empty from `row`: a value of JSON `null`, or an empty
/// string, which is what an empty text cell reads as (CSV has no other way to say it).
/// Recursive through nested objects (built via `KeySegment::Object`/`Array`/
/// `InnerObject`) and into array items too -- but never removes an array *element*
/// itself, even a bare `null` or `""` one; "omit empty cells" is a per-key/per-field
/// concept, not a positional one (an array's own blank-dropping, where that's wanted, is
/// `KeySegment::PlainArray`'s job at insertion time, not this row-wide pass). A string
/// of spaces is a value and is kept. For one column at a time, and by the column's own
/// type, see `Column::empty_output`.
pub fn omit_null_values(row: &mut IndexMap<String, Value>) {
    row.retain(|_, v| !is_empty_cell(v));
    for v in row.values_mut() {
        strip_nested_nulls(v);
    }
}

/// What an empty cell reads as: null, or text with nothing in it.
fn is_empty_cell(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.is_empty(),
        _ => false,
    }
}

fn strip_nested_nulls(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|_, v| !is_empty_cell(v));
            for v in map.values_mut() {
                strip_nested_nulls(v);
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                strip_nested_nulls(item);
            }
        }
        _ => {}
    }
}

/// Removes one key at a dot-separated path from `row`, recursing into nested objects
/// (built via `KeySegment::Object`) and, where a path segment is exactly `"$"`, into
/// every element of an array (built via `KeySegment::Array`/`PlainArray`) instead of a
/// literal object key named `"$"`. Independent of which source column produced the
/// nested structure -- unlike `Column.key = KeySegment::Excluded`, which suppresses a
/// whole column at the source, this targets the *final* output shape directly, so it
/// works the same regardless of how many columns fed into building it.
///
/// A path that doesn't exist, or whose shape doesn't match what the path implies (e.g.
/// a `"$"` segment where the value isn't actually an array), is silently a no-op --
/// same "unmatched is ignored, not an error" convention as an unmatched `--keys`
/// `source_key` elsewhere in this crate.
pub fn exclude_nested_path(row: &mut IndexMap<String, Value>, path: &[&str]) {
    let Some((first, rest)) = path.split_first() else { return };
    if rest.is_empty() {
        row.shift_remove(*first);
        return;
    }
    if let Some(value) = row.get_mut(*first) {
        exclude_path_in_value(value, rest);
    }
}

fn exclude_path_in_value(value: &mut Value, path: &[&str]) {
    let Some((first, rest)) = path.split_first() else { return };
    if *first == "$" {
        if let Value::Array(items) = value {
            for item in items.iter_mut() {
                exclude_path_in_value(item, rest);
            }
        }
        return;
    }
    let Value::Object(map) = value else { return };
    if rest.is_empty() {
        map.remove(*first);
    } else if let Some(next) = map.get_mut(*first) {
        exclude_path_in_value(next, rest);
    }
}

pub fn match_sheet_name_and_index(workbook: &mut Sheets<BufReader<File>>, opts: &OptionSet) -> (Vec<String>, Vec<String>, Vec<usize>) {
  let mut sheet_indices = vec![];
  let mut selected_names: Vec<String> = vec![];
  let sheet_names = workbook.worksheets().into_iter().map(|ws| ws.0).collect::<Vec<String>>();
  if let Some(sheet_keys) = opts.selected.clone() {
      for sheet_key in sheet_keys {
          if let Some(sheet_index) = sheet_names.iter().position(|s| s.to_snake_case() == sheet_key.to_snake_case()) {
              sheet_indices.push(sheet_index);
              selected_names.push(sheet_names[sheet_index].clone());
          }
      }
  }
  if sheet_indices.is_empty() && !opts.indices.is_empty() {
    for s_index in opts.indices.clone() {
      let sheet_index = s_index as usize;
      if let Some(sheet_name) = sheet_names.get(sheet_index) {
          sheet_indices.push(sheet_index);
          selected_names.push(sheet_name.to_owned());
      }
    }
  }
  if sheet_indices.is_empty() {
    sheet_indices = vec![0];
    if !sheet_names.is_empty() {
      selected_names.push(sheet_names[0].clone());
    }
  }
  (selected_names, sheet_names, sheet_indices)
}

#[cfg(test)]
mod tests {
  use super::*;
  use calamine::open_workbook_auto;

  // data/sample-data-2.ods has two worksheets: "Rsults-2" and "results 1"
  const SAMPLE_PATH: &str = "data/sample-data-2.ods";

  fn opts_selecting(sheet_key: &str) -> OptionSet {
    OptionSet::new(SAMPLE_PATH).sheet_name(sheet_key)
  }

  #[test]
  fn test_omit_null_values_drops_top_level_and_nested_nulls_and_empty_strings() {
    let mut row: IndexMap<String, Value> = serde_json::from_value(serde_json::json!({
      "title": "Title 1",
      "notes": "",
      "spaces": " ",
      "zero": 0,
      "off": false,
      "download_2": null,
      "measurements": {"weight": 60, "height": null, "unit": ""},
      "tags": ["a", null, "", "b"]
    })).unwrap();
    omit_null_values(&mut row);
    assert_eq!(
      serde_json::to_value(&row).unwrap(),
      serde_json::json!({
        "title": "Title 1",
        // only null and "" are empty: spaces, zero and false are values
        "spaces": " ",
        "zero": 0,
        "off": false,
        "measurements": {"weight": 60},
        // array *elements* are never dropped, only object keys -- see the function's
        // own doc comment for why (positional vs per-key are different concepts)
        "tags": ["a", null, "", "b"]
      })
    );
  }

  #[test]
  fn test_exclude_nested_path_removes_a_top_level_key() {
    let mut row: IndexMap<String, Value> = serde_json::from_value(serde_json::json!({
      "title": "Title 1",
      "width": 4.78
    })).unwrap();
    exclude_nested_path(&mut row, &["width"]);
    assert_eq!(serde_json::to_value(&row).unwrap(), serde_json::json!({ "title": "Title 1" }));
  }

  #[test]
  fn test_exclude_nested_path_removes_one_field_from_a_nested_object() {
    let mut row: IndexMap<String, Value> = serde_json::from_value(serde_json::json!({
      "title": "Title 1",
      "size": {"width": 4.78, "depth": 0.9, "height": 2.37}
    })).unwrap();
    exclude_nested_path(&mut row, &["size", "depth"]);
    assert_eq!(
      serde_json::to_value(&row).unwrap(),
      serde_json::json!({ "title": "Title 1", "size": {"width": 4.78, "height": 2.37} })
    );
  }

  #[test]
  fn test_exclude_nested_path_dollar_wildcard_recurses_into_every_array_item() {
    let mut row: IndexMap<String, Value> = serde_json::from_value(serde_json::json!({
      "addresses": [
        {"line1": "1 Road", "admin2": "Countyshire"},
        {"line1": "2 Street", "admin2": "Othercounty"}
      ]
    })).unwrap();
    exclude_nested_path(&mut row, &["addresses", "$", "admin2"]);
    assert_eq!(
      serde_json::to_value(&row).unwrap(),
      serde_json::json!({ "addresses": [{"line1": "1 Road"}, {"line1": "2 Street"}] })
    );
  }

  #[test]
  fn test_exclude_nested_path_unmatched_or_malformed_path_is_a_silent_no_op() {
    let original = serde_json::json!({
      "title": "Title 1",
      "size": {"width": 4.78}
    });
    // unmatched top-level key, unmatched nested key, and a "$" against a non-array all
    // leave the row untouched rather than erroring
    for path in [vec!["missing"], vec!["size", "missing"], vec!["title", "$", "x"]] {
      let mut row: IndexMap<String, Value> = serde_json::from_value(original.clone()).unwrap();
      exclude_nested_path(&mut row, &path.iter().map(|s| *s).collect::<Vec<_>>());
      assert_eq!(serde_json::to_value(&row).unwrap(), original, "path {:?} should be a no-op", path);
    }
  }

  #[test]
  fn test_sheet_name_matching_is_case_insensitive_and_ignores_punctuation() {
    let mut workbook = open_workbook_auto(SAMPLE_PATH).unwrap();
    // exact, uppercase, lowercase, and punctuation/whitespace variants should all match
    // the same real sheet name "results 1" via snake_case comparison
    for variant in ["results 1", "RESULTS 1", "Results_1", "results-1", "  results   1  "] {
      let opts = opts_selecting(variant);
      let (selected_names, _sheet_names, sheet_indices) = match_sheet_name_and_index(&mut workbook, &opts);
      assert_eq!(selected_names, vec!["results 1".to_string()], "variant '{}' should match 'results 1'", variant);
      assert_eq!(sheet_indices, vec![1], "variant '{}' should resolve to index 1", variant);
    }
  }

  #[test]
  fn test_sheet_name_matching_handles_names_with_no_spaces() {
    // sheet names like "Sheet1", "Sheet2" (no internal separators at all) should still
    // match themselves case-insensitively
    let mut workbook = open_workbook_auto(SAMPLE_PATH).unwrap();
    for variant in ["Rsults-2", "rsults-2", "RSULTS-2", "rsults_2"] {
      let opts = opts_selecting(variant);
      let (selected_names, _sheet_names, sheet_indices) = match_sheet_name_and_index(&mut workbook, &opts);
      assert_eq!(selected_names, vec!["Rsults-2".to_string()], "variant '{}' should match 'Rsults-2'", variant);
      assert_eq!(sheet_indices, vec![0]);
    }
  }

  #[test]
  fn test_sheet_name_matching_falls_back_to_first_sheet_when_unmatched() {
    let mut workbook = open_workbook_auto(SAMPLE_PATH).unwrap();
    let opts = opts_selecting("nonexistent sheet name");
    let (selected_names, sheet_names, sheet_indices) = match_sheet_name_and_index(&mut workbook, &opts);
    assert_eq!(sheet_names, vec!["Rsults-2".to_string(), "results 1".to_string()]);
    // no match found -> falls back to the first sheet, not an error
    assert_eq!(selected_names, vec!["Rsults-2".to_string()]);
    assert_eq!(sheet_indices, vec![0]);
  }

  #[test]
  fn test_sheet_index_selection_still_works() {
    let mut workbook = open_workbook_auto(SAMPLE_PATH).unwrap();
    let opts = OptionSet::new(SAMPLE_PATH).sheet_index(1);
    let (selected_names, _sheet_names, sheet_indices) = match_sheet_name_and_index(&mut workbook, &opts);
    assert_eq!(selected_names, vec!["results 1".to_string()]);
    assert_eq!(sheet_indices, vec![1]);
  }
}

