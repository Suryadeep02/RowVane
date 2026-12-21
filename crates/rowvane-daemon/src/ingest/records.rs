use super::{Encoding, MAX_TRANSACTION_BYTES};
use crate::api::decode;
use rowvane_core::{
    Column, DataType, Error, Result, Row, Schema, Value,
    durable::{DecimalU64, SourceChange, SourceEvent, SourceMode},
};

pub(super) struct Records<'a> {
    bytes: &'a [u8],
    format: Encoding,
    schema: Schema,
    pub(super) byte: usize,
    pub(super) line: usize,
}

impl<'a> Records<'a> {
    pub(super) fn new(bytes: &'a [u8], format: Encoding, schema: Schema) -> Result<Self> {
        let mut records = Self {
            bytes,
            format,
            schema,
            byte: 0,
            line: 1,
        };
        if format != Encoding::Ndjson {
            let prefix: &[&str] = if format == Encoding::Csv {
                &["op", "revision"]
            } else {
                &[]
            };
            let raw = records.next()?.unwrap_or_default();
            let expected = prefix.iter().copied().chain(
                records
                    .schema
                    .columns()
                    .iter()
                    .map(|column| column.name.as_str()),
            );
            let fields = std::str::from_utf8(raw).ok().and_then(|text| {
                csv_fields(
                    text,
                    prefix.len() + records.schema.columns().len(),
                    format == Encoding::CsvSnapshot,
                )
                .ok()
            });
            if fields.is_none_or(|fields| !fields.iter().map(|(v, _)| v.as_str()).eq(expected)) {
                return Err(invalid(
                    1,
                    0,
                    "CSV header differs from the typed column mapping",
                ));
            }
        }
        Ok(records)
    }

    pub(super) fn done(&self) -> bool {
        self.byte == self.bytes.len()
    }

    pub(super) fn primary_key(&self) -> usize {
        self.schema.primary_key()
    }

    pub(super) fn next(&mut self) -> Result<Option<&'a [u8]>> {
        if self.done() {
            return Ok(None);
        }
        let tail = &self.bytes[self.byte..];
        if self.format == Encoding::CsvSnapshot {
            let header = self.byte == 0;
            let record = if header { strip_utf8_bom(tail) } else { tail };
            let limit = if header {
                record.len()
            } else {
                MAX_TRANSACTION_BYTES
            };
            let (length, lines) = snapshot_record_end(record, limit)
                .map_err(|reason| invalid(self.line, self.byte, reason))?;
            self.byte += tail.len() - record.len() + length;
            self.line += lines;
            return Ok(Some(strip_line_ending(&record[..length])));
        }
        let len = tail
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(tail.len(), |end| end + 1);
        self.byte += len;
        self.line += 1;
        Ok(Some(strip_line_ending(&tail[..len])))
    }

    pub(super) fn event(&self, bytes: &[u8], mode: SourceMode) -> Result<SourceEvent> {
        let event: SourceEvent = match self.format {
            Encoding::Ndjson => decode(bytes).map_err(|_| invalid_event())?,
            Encoding::Csv => self.csv_event(bytes, mode)?,
            Encoding::CsvSnapshot => {
                let fields = read_csv_fields(bytes, self.schema.columns().len(), true)?;
                let row = self.csv_row(&fields)?;
                SourceEvent {
                    revision: Some(DecimalU64::new(1)),
                    change: SourceChange::Upsert { row },
                }
            }
        };
        if event.revision.is_some() != (mode == SourceMode::Versioned) {
            return Err(invalid_event());
        }
        if self.format != Encoding::Ndjson {
            return Ok(event);
        }
        match &event.change {
            SourceChange::Upsert { row } => {
                self.schema.validate(row).map_err(|_| invalid_event())?
            }
            SourceChange::Delete { key } => {
                key.validate().map_err(|_| invalid_event())?;
                if key.is_null()
                    || key.data_type() != self.schema.columns()[self.schema.primary_key()].data_type
                {
                    return Err(invalid_event());
                }
            }
        }
        Ok(event)
    }

    fn csv_event(&self, bytes: &[u8], mode: SourceMode) -> Result<SourceEvent> {
        let fields = read_csv_fields(bytes, self.schema.columns().len() + 2, false)?;
        let (operation, revision, values) = (&fields[0], &fields[1], &fields[2..]);
        let revision = match mode {
            SourceMode::ArrivalOrder if revision.0.is_empty() && !revision.1 => None,
            SourceMode::Versioned => {
                let value = revision
                    .0
                    .parse::<u64>()
                    .ok()
                    .filter(|value| value.to_string() == revision.0)
                    .ok_or_else(|| csv_problem("revision must be a canonical unsigned integer"))?;
                Some(DecimalU64::new(value))
            }
            _ => return Err(csv_problem("revision must be empty in arrival-order mode")),
        };
        let primary = self.schema.primary_key();
        let change =
            match operation.0.as_str() {
                "upsert" => SourceChange::Upsert {
                    row: self.csv_row(values)?,
                },
                "delete" => {
                    if let Some((index, _)) = values.iter().enumerate().find(|(index, value)| {
                        *index != primary && (!value.0.is_empty() || value.1)
                    }) {
                        return Err(csv_problem(format!(
                            "delete requires empty non-key column {:?}",
                            self.schema.columns()[index].name.as_str()
                        )));
                    }
                    SourceChange::Delete {
                        key: csv_value(&values[primary], &self.schema.columns()[primary])?,
                    }
                }
                _ => return Err(csv_problem("operation must be upsert or delete")),
            };
        Ok(SourceEvent { revision, change })
    }

    fn csv_row(&self, values: &[(String, bool)]) -> Result<Row> {
        values
            .iter()
            .zip(self.schema.columns())
            .map(|(value, column)| csv_value(value, column))
            .collect()
    }
}

fn strip_utf8_bom(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes)
}

pub(super) fn snapshot_header(prefix: &[u8], limit: usize) -> Result<Vec<String>> {
    let bytes = strip_utf8_bom(prefix);
    let (length, _) = snapshot_record_end(bytes, limit).map_err(|reason| invalid(1, 0, reason))?;
    let text = std::str::from_utf8(strip_line_ending(&bytes[..length]))
        .map_err(|_| invalid(1, 0, "CSV header is not valid UTF-8"))?;
    let max_fields = text.bytes().filter(|byte| *byte == b',').count() + 1;
    let fields =
        csv_fields_at_most(text, max_fields, true).map_err(|reason| invalid(1, 0, reason))?;
    Ok(fields.into_iter().map(|(name, _)| name).collect())
}

fn strip_line_ending(bytes: &[u8]) -> &[u8] {
    if let Some(text) = bytes.strip_suffix(b"\n") {
        text.strip_suffix(b"\r").unwrap_or(text)
    } else {
        bytes
    }
}

fn snapshot_record_end(
    bytes: &[u8],
    limit: usize,
) -> std::result::Result<(usize, usize), &'static str> {
    let bounded = &bytes[..bytes.len().min(limit)];
    let (mut index, mut lines) = (0, 0);
    let mut quoted = false;
    let mut field_start = true;
    while index < bounded.len() {
        match bounded[index] {
            b'\n' => {
                lines += 1;
                if !quoted {
                    return Ok((index + 1, lines));
                }
            }
            b'"' if quoted => {
                if bounded.get(index + 1) == Some(&b'"') {
                    index += 1;
                } else {
                    quoted = false;
                }
            }
            b'"' if field_start => {
                quoted = true;
                field_start = false;
            }
            b',' if !quoted => field_start = true,
            _ => field_start = false,
        }
        index += 1;
    }
    if bytes.len() > limit {
        return Err("CSV record exceeds the transaction byte limit");
    }
    if quoted {
        return Err("unterminated quoted CSV field");
    }
    Ok((bounded.len(), lines + 1))
}

pub(super) fn read_csv_fields(
    bytes: &[u8],
    columns: usize,
    multiline: bool,
) -> Result<Vec<(String, bool)>> {
    let text = std::str::from_utf8(bytes).map_err(|_| csv_problem("CSV row is not valid UTF-8"))?;
    csv_fields(text, columns, multiline).map_err(csv_problem)
}

fn csv_fields(
    text: &str,
    columns: usize,
    multiline: bool,
) -> std::result::Result<Vec<(String, bool)>, &'static str> {
    let fields = csv_fields_at_most(text, columns, multiline)?;
    if fields.len() != columns {
        return Err("CSV row has too few fields");
    }
    Ok(fields)
}

fn csv_fields_at_most(
    mut text: &str,
    columns: usize,
    multiline: bool,
) -> std::result::Result<Vec<(String, bool)>, &'static str> {
    if !multiline && text.contains('\r') {
        return Err("CSV change records must fit on one physical line");
    }
    let mut fields = Vec::with_capacity(columns.min(64));
    loop {
        if fields.len() == columns {
            return Err("CSV row has too many fields");
        }
        if let Some(mut quoted) = text.strip_prefix('"') {
            let mut value = String::new();
            loop {
                let (before_quote, after_quote) = quoted
                    .split_once('"')
                    .ok_or("unterminated quoted CSV field")?;
                value.push_str(before_quote);
                if let Some(tail) = after_quote.strip_prefix('"') {
                    value.push('"');
                    quoted = tail;
                } else {
                    text = after_quote;
                    break;
                }
            }
            fields.push((value, true));
        } else {
            let end = text.find(',').unwrap_or(text.len());
            let (value, tail) = text.split_at(end);
            if value.contains(['"', '\r', '\n']) {
                return Err("quote or line break in an unquoted CSV field");
            }
            fields.push((value.to_owned(), false));
            text = tail;
        }
        if text.is_empty() {
            return Ok(fields);
        }
        text = text
            .strip_prefix(',')
            .ok_or("expected a comma after a quoted CSV field")?;
    }
}

fn csv_value(field: &(String, bool), column: &Column) -> Result<Value> {
    let name = column.name.as_str();
    let kind = column.data_type;
    typed_csv_value(field, column).map_err(|issue| {
        csv_problem(match issue {
            CellIssue::InvalidType => format!("column {name:?} expects {kind}"),
            CellIssue::NullNotAllowed => format!("column {name:?} does not allow NULL"),
            CellIssue::ValueLimit => format!("column {name:?} exceeds the {kind} limit"),
        })
    })
}

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CellIssue {
    InvalidType,
    NullNotAllowed,
    ValueLimit,
}

pub(super) fn typed_csv_value(
    field: &(String, bool),
    column: &Column,
) -> std::result::Result<Value, CellIssue> {
    let value = scalar(field, column.data_type).ok_or(CellIssue::InvalidType)?;
    if value.is_null() && !column.nullable {
        return Err(CellIssue::NullNotAllowed);
    }
    value.validate().map_err(|_| CellIssue::ValueLimit)?;
    Ok(value)
}

pub(super) fn csv_null(field: &(String, bool)) -> bool {
    field.0 == "null" && !field.1
}

pub(super) fn scalar(field: &(String, bool), data_type: DataType) -> Option<Value> {
    let text = &field.0;
    let is_null = csv_null(field);
    Some(match data_type {
        DataType::Int64 if is_null => Value::Int64(None),
        DataType::Int64 => Value::parse_int64(text).ok()?,
        DataType::Text if is_null => Value::Text(None),
        DataType::Text => Value::Text(Some(text.clone())),
        DataType::Bool if is_null => Value::Bool(None),
        DataType::Bool => Value::Bool(Some(text.parse().ok()?)),
        DataType::Decimal(kind) if is_null => Value::Decimal(kind, None),
        DataType::Decimal(kind) => Value::parse_decimal(kind, text).ok()?,
        DataType::TimestampUtc if is_null => Value::TimestampUtc(None),
        DataType::TimestampUtc => Value::parse_timestamp_utc(text)
            .or_else(|_| Value::parse_timestamp_text(text))
            .ok()?,
        DataType::Int128 => return None,
    })
}

pub(super) fn invalid(line: usize, byte: usize, reason: &str) -> Error {
    Error::new(
        "IMPORT_RECORD",
        format!("line {line}, byte {byte}: {reason}"),
    )
}

fn invalid_event() -> Error {
    Error::new("IMPORT_RECORD", "invalid operation, revision or typed row")
}

fn csv_problem(reason: impl Into<String>) -> Error {
    Error::new("IMPORT_RECORD", reason)
}
