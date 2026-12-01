[![mirror](https://img.shields.io/badge/mirror-github-blue)](https://github.com/neilg63/spreadsheet-to-json)
[![crates.io](https://img.shields.io/crates/v/spreadsheet-to-json.svg)](https://crates.io/crates/spreadsheet-to-json)
[![docs.rs](https://docs.rs/spreadsheet-to-json/badge.svg)](https://docs.rs/spreadsheet-to-json)

# spreadsheet-to-json

Converts spreadsheets and CSV files to JSON or JSON Lines, directly or asynchronously.

It builds on [calamine](https://crates.io/crates/calamine) and [csv](https://crates.io/crates/csv) to read files, [tokio](https://crates.io/crates/tokio) for asynchronous work, and [serde_json](https://crates.io/crates/serde_json) for output.

Supported formats:

- Excel 2007+ workbooks (*.xlsx*) and macro-enabled workbooks (*.xlsm*, read as plain data)
- Excel 2007+ binary (*.xlsb*)
- Excel 97-2004 (*.xls*)
- OpenDocument spreadsheets (*.ods*)
- Comma- and tab-separated values (*.csv*, *.tsv*)

## Features

- Fast: 10,000 rows in under 0.4 seconds
- Output as one JSON document or as JSON Lines, with large files saved row by row through a callback
- Formula cells are read as their calculated values
- Excel serial datetimes and ISO datetimes are both written as ISO 8601
- Numbers, booleans, dates and times typed as text can be cast per column
- A header row can be given, detected, or spread over several rows
- Columns can be renamed, left out, nested, grouped into arrays, joined together or split into parts
- Rows can be filtered by column values
- Empty cells can be left out of the output, row-wide or one column at a time

## Core functions

- `process_spreadsheet_direct(opts: &OptionSet)`: reads the file and returns the rows; for synchronous code.
- `process_spreadsheet_immediate(opts: &OptionSet)`: the same, awaited inside an async function.
- `process_spreadsheet_async(opts: &OptionSet, save_func: SaveRowFn, out_ref: Option<&str>)`: hands each row to a callback instead of collecting them.

All three return `Result<ResultSet, GenericError>`; the error type is `spreadsheet_to_json::error::GenericError`.

## Options

Build an `OptionSet` with `OptionSet::new("path/to/spreadsheet.xlsx")` and chain setters:

| Setter | Effect |
|---|---|
| `.sheet_index(index: u32)` | Zero-based sheet index |
| `.sheet_name(name: &str)` | Sheet name, matched without regard to case, spaces or punctuation |
| `.sheet_indices(&[u32])`, `.sheet_names(&[String])` | Several sheets, for preview mode |
| `.header_row(row: usize)` | Zero-based header row, where a title or notes come first |
| `.data_row_index(row: usize)` | First data row, where rows between the header and the data are to be skipped |
| `.header_row_span(span: usize)` | Number of rows that make up the header; their labels are joined with `_` |
| `.detect_header()` | Guess the header and first data row where neither is given |
| `.omit_header()` | No header row: columns are named `a`, `b`, ... or `c01`, `c02`, ... |
| `.field_name_mode(system: &str, override_header: bool)` | `"a1"` or `"c01"` naming for columns without a header, or for all columns when `override_header` is true |
| `.max_row_count(max: u32)` | Rows scanned (10,000 by default) |
| `.limit_row_count(limit: u32)` | Stop once this many rows have been returned; with a filter, this counts matching rows |
| `.json_lines()` | One JSON object per line |
| `.read_mode_async()` | Rows go to the callback of `process_spreadsheet_async` |
| `.read_mode_preview()` | The first rows of every sheet |
| `.override_headers(keys: &[&str])` | New keys for the columns, in order |
| `.override_columns(cols: &[Value])` | Column settings as JSON objects, described below |

Row-wide settings sit on `opts.rows` (a `RowOptionSet`): `decimal_comma`, `datetime_mode`, `omit_null_values`, `filter_rules` and `excluded_paths`.

## Columns

A column is a `Column` built in Rust or a JSON object passed to `override_columns`:

| JSON key | Meaning |
|---|---|
| `source_key` | The column's own header key. Without it, settings apply by position |
| `key` | The output key: a string, a dotted path through `KeySegment::from_dot_path`, or a [nested key](#nested-output) |
| `format` | How cells are read; see below |
| `default` | The value for an empty cell |
| `datetime_mode` | `date`, `time` or `hm` for genuine datetime cells of an `auto` column |
| `decimal_comma` | Read a comma as the decimal mark and dots as thousands separators: `1.234,5` is 1234.5 |
| `empty_output` | Whether the key is written where the cell is empty; see [Empty cells](#empty-cells) |
| `combine` | Other columns to join to this one; see [Joining columns](#joining-columns) |
| `mismatch` | Strict reading of numbers and booleans; see [Cells of the wrong type](#cells-of-the-wrong-type) |

```rust
use spreadsheet_to_json::*;
use spreadsheet_to_json::serde_json::json;

let opts = OptionSet::new("path/to/prices.ods")
    .sheet_index(1)
    .override_columns(&[
        json!({ "source_key": "unit_price", "key": "price", "format": "d2" }),
        json!({ "source_key": "in_stock", "format": "truthy", "default": false }),
    ]);
```

### Formats

| Format | Reads the cell as |
|---|---|
| `auto` | Its own type (the default) |
| `text` | Text; an empty cell is `""`, never `null` |
| `integer` | A whole number, the decimal part cut off: 1.999 is 1 |
| `d0` ... `d8` | A number rounded to that many decimal places; `d0` gives an integer, 1.5 becoming 2 |
| `float` | A number as it is |
| `boolean` | `true` for numbers of 1 or more, `1` and `true`; `false` for smaller numbers, `0` and `false`; otherwise `null` |
| `truthy` | The same, plus common words such as `Y`, `Yes`, `N` and `No` |
| `truthy:oui,non` | Your own words for true and false |
| `date` | `2026-07-19` |
| `datetime` | `2026-07-19T17:45:00.000Z` |
| `ds` | `2026-07-19T17:45:00` |
| `time` | `17:45:00` |
| `hm` | `17:45` |
| `float[](;)` | A list: the cell is split on the separator (a comma if none is given) and each piece read as the format before the brackets |
| `int{width height}(x)` | An object with those names; see [Splitting a cell](#splitting-a-cell) |

Numeric formats take the first number in a text cell (`£1,250.00` is 1250) and read scientific notation (`1.5e3`). In an `auto` column `1E5` stays text, since product codes look the same.

### Dates and times in text

The date and time formats apply to native datetime cells and to text alike. In text:

- Dates may be in any order with `-`, `/` or `.` between the parts: `19/07/2026`, `2026-7-19`.
- The time after a date, or on its own, is read as it is typed: `17:45`, `9:5`, `5:45 PM`, `3pm`, `12.30 a.m.`, `11.47`, `0930`.
- AM or PM after a twenty-four-hour time it agrees with (`14:00pm`) is passed over; one that contradicts it (`14:00am`) is not a time.
- A numeric cell of a workbook in a `time` or `hm` column is read with its decimals as minutes: `12.3` is `12:30`. This undoes what a spreadsheet does to a time typed with a dot.
- `time` and `hm` also pass durations beyond 23 hours (`27:45:00`).
- A cell that cannot be read gives the column's `default`, or `null`.

An Excel cell formatted as a time only is written as a bare time, not as a datetime in 1899.

## Nested output <a id="nested-output"></a>

A column's `key` is a `KeySegment`, which says where its value lands in the row:

- `Simple(key)`: a field of the row. A plain string key gives this.
- `Excluded`: the column is left out.
- `Object(key, next)`: inside the object `key`. Columns sharing `key` share the object.
- `Array(container, identifier, key_field, next)`: inside the item of the `container` array whose `key_field` equals `identifier`, created if it is not there.
- `InnerObject(identifier, field, next)`: adds `field: identifier` to the current array item and carries on in it.
- `PlainArray(container)`: pushed onto the `container` array as a bare value. Empty cells are left out; a row with none gives `[]`.

`KeySegment::from_dot_path("geo.lat")` builds the `Object` chain for a dotted path, so `geo.lat` and `geo.lng` land in one `geo` object.

In JSON a string is a `Simple` key and anything else is an object with a `type`:

| `"type"` | Other fields |
| --- | --- |
| `"excluded"` | |
| `"simple"` | `"key"` |
| `"object"` | `"key"`, `"next"` |
| `"array"` | `"container"`, `"identifier"` (string or number), `"key_field"`, `"next"` |
| `"inner_object"` | `"identifier"` (string or number), `"field"`, `"next"` |
| `"plain_array"` | `"container"` |

```json
{
  "source_key": "sales_2025",
  "key": {
    "type": "array",
    "container": "sales",
    "identifier": 2025,
    "key_field": "year",
    "next": { "type": "simple", "key": "amount" }
  }
}
```

[`examples/key_segment_nesting.rs`](examples/key_segment_nesting.rs) has five runnable demos:

```sh
cargo run --example key_segment_nesting
```

`RowOptionSet::excluded_paths` removes paths from the finished row, e.g. `["size", "depth"]`; `"$"` stands for every item of an array.

## Empty cells <a id="empty-cells"></a>

`RowOptionSet::omit_null_values` leaves out every key whose cell was empty, through nested objects too, instead of writing `"key": null` or `"key": ""`. A string of spaces, `0` and `false` are values and stay. Array items are never removed.

A column's `empty_output` settles the matter for that column, whatever the row-wide option says:

| Value | The key is left out |
|---|---|
| `auto` (the default) | where `omit_null_values` is set and the value is `null` or `""`, unless the column has a `default` |
| `skip` | where the cell holds no value of the column's type |
| `omit_null` | only where the value is `null` after conversion; `""` stays |
| `keep` | never |

For `skip`, a number column has no value where the cell is not a number (blank or `n/a` alike), a boolean column where it is neither true nor false, and any other column where it is `null` or `""`.

Filter rules run before any key is left out and still see it.

## Joining columns <a id="joining-columns"></a>

A column can take the cells of other columns and write one value under its own key. The other columns are named by their header keys and are left out of the row unless `keep_sources` is set.

```rust
// a date column and a time column as one datetime: "2026-07-19T14:30:00.000Z"
Column::from_source_key_with_format("day", Some("starts_at"), Format::Auto, None, DateTimeMode::Full, false)
    .set_combine(Combine::datetime("start"));

// text joined on a space, empty cells left out: "Ada Lovelace", not "Ada  Lovelace"
Column::from_source_key_with_format("first", Some("name"), Format::Text, None, DateTimeMode::Full, false)
    .set_combine(Combine::text(&["middle", "last"], " "));
```

As JSON: `"combine": {"with": "start", "mode": "datetime"}` or
`"combine": {"with": ["middle", "last"], "separator": " ", "skip_empty": true, "keep_sources": false}`.

- `datetime`: either column may hold the date, and the time is read as it is typed (`5:45 PM`, `3pm`, `11.47`, `0930`). A date with no time, or with a cell that is not a time of day (`27:45`, `noon`), is midnight; a time with no date is `null`. `Format::DateTimeSimple` on the column drops the milliseconds and `Z`.
- `text`: an empty `separator` joins the cells directly. With `skip_empty: false` every cell takes its place, so `020`, `7946` and an empty cell joined on `-` give `020-7946-`.

## Splitting a cell <a id="splitting-a-cell"></a>

Where `text[](,)` splits a cell into a list, names in braces make it an object: `int{width height}(x)` turns `1024x800` into `{"width": 1024, "height": 800}`.

- The names are separated by spaces, commas or semicolons.
- The cell is split into at most as many pieces as there are names, so the last name takes the rest: `text{first last}( )` gives `Ada King Lovelace` a `last` of `King Lovelace`.
- A name with no piece is `null`.
- With no format before the brace, a piece that is a number is a number and anything else is text.

## Cells of the wrong type <a id="cells-of-the-wrong-type"></a>

A number column normally takes the first number it finds in a text cell, so `200-400` reads as `200`. With `mismatch` set the column is read strictly: a text cell has to be a number (or, in a boolean column, a boolean) from end to end. One that is not leaves the column's own field as its `default`, or `null`, and its text can go to other fields:

```rust
Column::from_source_key_with_format("population", Some("pop"), Format::Integer, None, DateTimeMode::Full, false)
    .set_mismatch(Mismatch::notes("pop_notes").with_range("pop_range"));
```

| Cell | Row |
|---|---|
| `2400` | `{"pop": 2400}` |
| `1,250` | `{"pop": 1250}` |
| `unknown` | `{"pop": null, "pop_notes": "unknown"}` |
| `200-400`, `200 to 400` | `{"pop": null, "pop_range": [200, 400]}` |

As JSON: `"mismatch": {"notes": "pop_notes", "range": "pop_range"}`, or `"mismatch": true` for strict reading alone. The two fields are only written in rows that need them, and are not in the header list.

## Filtering rows

`RowOptionSet::filter_rules` holds a `FilterCondition`: a `Match` on one field, or `And`, `Or` and `Not` over other conditions. A `ColumnMatch` names the field (`ColumnMatch::at_path` for a nested one) and a `FilterMatch`:

- text: `Exact`, `StartsWith`, `EndsWith`, `Contains`, each with a `MatchMode` (case-sensitive, case-insensitive, or letters and digits only)
- order: `Gt`, `Gte`, `Lt`, `Lte`, `Between`, `NotBetween`
- sets: `OneOf` for a single value, `AnyOneOf` for an array field
- `NotEmpty`, and `Custom` for your own test

```rust
let mut opts = OptionSet::new("path/to/towns.csv").limit_row_count(50);
opts.rows.set_rules(FilterCondition::And(vec![
    FilterCondition::Match(ColumnMatch::new("country", FilterMatch::Exact(json!("fr"), MatchMode::Ci))),
    FilterCondition::Match(ColumnMatch::new("pop", FilterMatch::Gte(json!(10000)))),
]));
```

A row with no such field does not match. To drop rows without a valid number, read the column strictly with `mismatch` and add a `NotEmpty` rule on its field.

## Result set

| Field | Holds |
|---|---|
| `filename`, `extension` | The file read |
| `selected` | The sheet or sheets read |
| `sheets` | Every sheet name in the workbook |
| `keys` | The column keys |
| `num_rows` | Rows read |
| `data` | The rows, as `IndexMap<String, Value>` |
| `header_row_index`, `body_start_index` | The header and first data rows actually used, given or detected |
| `out_ref` | An optional reference to where rows were saved: a file name, URL or database id |

Methods:

- `to_json()`: the whole result as a `serde_json::Value`
- `json_data()`: the rows alone, as a JSON array
- `to_vec()`: the rows as `Vec<IndexMap<String, Value>>`
- `rows()`: each row as a JSON string
- `to_output_lines(json_lines: bool)`: plain-text lines for a terminal

## Examples

The main implementation is the [spread-cli](https://github.com/neilg63/spreadsheet_to_json_cli) command line tool, which adds a short text syntax for most of the column options above.

### Immediate conversion

```rust
use spreadsheet_to_json::*;
use spreadsheet_to_json::serde_json::json;

fn main() {
    let opts = OptionSet::new("path/to/spreadsheet.xlsx").sheet_index(1);
    let json_value = match process_spreadsheet_direct(&opts) {
        Ok(result) => result.to_json(),
        Err(error) => json!({ "error": true, "key": error.to_string() }),
    };
    println!("{}", json_value);
}
```

### Preview every worksheet

```rust
use spreadsheet_to_json::*;
use spreadsheet_to_json::error::GenericError;

fn main() -> Result<(), GenericError> {
    // the first 10 rows of each sheet
    let opts = OptionSet::new("path/to/workbook.xlsx")
        .read_mode_preview()
        .max_row_count(10);
    let result = process_spreadsheet_direct(&opts)?;
    for line in result.to_output_lines(true) {
        println!("{}", line);
    }
    Ok(())
}
```

### Saving rows as they are read

```rust
use spreadsheet_to_json::*;
use spreadsheet_to_json::error::GenericError;
use spreadsheet_to_json::indexmap::IndexMap;
use spreadsheet_to_json::serde_json::Value;

#[tokio::main]
async fn main() -> Result<(), GenericError> {
    let opts = OptionSet::new("path/to/spreadsheet.xlsx").read_mode_async();

    // called once for each row; save it to a database, a queue or a file here
    let save_row = |row: IndexMap<String, Value>| -> Result<(), GenericError> {
        println!("{}", Value::Object(row.into_iter().collect()));
        Ok(())
    };

    // the result has no rows of its own, only the reference given here
    let result = process_spreadsheet_async(&opts, Box::new(save_row), Some("import_42")).await?;
    println!("{}", result.to_json());
    Ok(())
}
```

## Version history <a id="version-history"></a>

- **0.5.4** Columns can be joined (`combine`), split into named parts (`int{width height}(x)`) and read strictly (`mismatch`). `KeySegment::from_dot_path` for dotted output keys. Times typed with AM/PM, dots or no leading zeros are read through `fuzzy-datetime` 0.1.6, also after a date in the same cell. AM or PM that contradicts a twenty-four-hour time is no longer passed over. Fixed for CSV files: custom truthy words (`truthy:oui,non`) were left as text, as were numbers with both a thousands dot and a decimal comma (`1.234,5`).
- **0.5.3** Per-column `empty_output`. `omit_null_values` also leaves out empty strings. Scientific notation in number columns.
- **0.5.2** `calamine` 0.38. Indented OpenDocument files, as scripts write them, now open.
- **0.5.1** Empty cells in date and time columns give the column's default.
- **0.5.0** Row filtering (`FilterCondition`) and `limit_row_count`.
- **0.4.0** Nested output through `KeySegment`, list formats (`float[](;)`) and `omit_null_values`.
- **0.3.2** Dates in text in any order; bare times, AM/PM and dotted times in `time` and `hm` columns; `d1` to `d8` round native numbers too.
- **0.3.1** `ResultSet` reports the header and first data rows actually used.
- **0.3.0** Breaking: `DateTimeMode` replaces the `date_only` and `time_only` booleans. Added the `time`, `hm` and `ds` formats. Time-only Excel cells no longer carry the date 1899-12-31.
- **0.2.3** *.xlsm* support.
- **0.2.2** Per-column date formats apply to native datetime cells; the header row no longer leaks into the data when a column has a format.
- **0.2.1** `source_key` matches a column by its header instead of its position.
- **0.2.0** `calamine` 0.36; CSV files respect the default row cap.
- **0.1.x** First releases: *.xlsb* support, preview of several worksheets, `process_spreadsheet_direct` and `process_spreadsheet_async`, A1 and C01 column names.
