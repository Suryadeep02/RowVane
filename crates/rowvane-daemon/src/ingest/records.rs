use super::Encoding;
use crate::api::decode;
use rowvane_core::{
    DataType, Error, Result, Row, Schema, Value,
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
            let expected = prefix.iter().copied().chain(
                records
                    .schema
                    .columns()
                    .iter()
                    .map(|column| column.name.as_str()),
            );
            let mut header_reader = bytes.split_inclusive(|byte| *byte == b'\n');
            let raw = header_reader.next().unwrap_or_default();
            let fields = std::str::from_utf8(strip_line_ending(raw))
                .ok()
                .and_then(|text| csv_fields(text, prefix.len() + records.schema.columns().len()));
            if fields.is_none_or(|fields| !fields.iter().map(|(v, _)| v.as_str()).eq(expected)) {
                return Err(invalid(
                    1,
                    0,
                    "CSV header differs from the typed column mapping",
                ));
            }
            records.next();
        }
        Ok(records)
    }

    pub(super) fn done(&self) -> bool {
        self.byte == self.bytes.len()
    }

    pub(super) fn primary_key(&self) -> usize {
        self.schema.primary_key()
    }

    pub(super) fn next(&mut self) -> Option<&'a [u8]> {
        if self.done() {
            return None;
        }
        let tail = &self.bytes[self.byte..];
        let len = tail
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(tail.len(), |end| end + 1);
        self.byte += len;
        self.line += 1;
        Some(strip_line_ending(&tail[..len]))
    }

    pub(super) fn event(&self, bytes: &[u8], mode: SourceMode) -> Result<SourceEvent> {
        let event: SourceEvent = match self.format {
            Encoding::Ndjson => decode(bytes).map_err(|_| invalid_event())?,
            Encoding::Csv => self.csv_event(bytes, mode).ok_or_else(invalid_event)?,
            Encoding::CsvSnapshot => {
                let text = std::str::from_utf8(bytes).map_err(|_| invalid_event())?;
                let fields =
                    csv_fields(text, self.schema.columns().len()).ok_or_else(invalid_event)?;
                let row = self.csv_row(&fields).ok_or_else(invalid_event)?;
                SourceEvent {
                    revision: Some(DecimalU64::new(1)),
                    change: SourceChange::Upsert { row },
                }
            }
        };
        if event.revision.is_some() != (mode == SourceMode::Versioned) {
            return Err(invalid_event());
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

    fn csv_event(&self, bytes: &[u8], mode: SourceMode) -> Option<SourceEvent> {
        let text = std::str::from_utf8(bytes).ok()?;
        let fields = csv_fields(text, self.schema.columns().len() + 2)?;
        let [operation, revision, values @ ..] = fields.as_slice() else {
            return None;
        };
        let revision = match mode {
            SourceMode::ArrivalOrder if revision.0.is_empty() && !revision.1 => None,
            SourceMode::Versioned => {
                let value: u64 = revision.0.parse().ok()?;
                if value.to_string() != revision.0 {
                    return None;
                }
                Some(DecimalU64::new(value))
            }
            _ => return None,
        };
        let primary = self.schema.primary_key();
        let change = match operation.0.as_str() {
            "upsert" => SourceChange::Upsert {
                row: self.csv_row(values)?,
            },
            "delete"
                if values
                    .iter()
                    .enumerate()
                    .all(|(idx, value)| idx == primary || (value.0.is_empty() && !value.1)) =>
            {
                SourceChange::Delete {
                    key: scalar(&values[primary], self.schema.columns()[primary].data_type)?,
                }
            }
            _ => return None,
        };
        Some(SourceEvent { revision, change })
    }

    fn csv_row(&self, values: &[(String, bool)]) -> Option<Row> {
        values
            .iter()
            .zip(self.schema.columns())
            .map(|(value, column)| scalar(value, column.data_type))
            .collect()
    }
}

fn strip_line_ending(bytes: &[u8]) -> &[u8] {
    if let Some(text) = bytes.strip_suffix(b"\n") {
        text.strip_suffix(b"\r").unwrap_or(text)
    } else {
        bytes
    }
}

fn csv_fields(mut text: &str, columns: usize) -> Option<Vec<(String, bool)>> {
    if text.contains('\r') {
        return None;
    }
    let mut fields = Vec::with_capacity(columns);
    loop {
        if fields.len() == columns {
            return None;
        }
        if let Some(mut quoted) = text.strip_prefix('"') {
            let mut value = String::new();
            loop {
                let (before_quote, after_quote) = quoted.split_once('"')?;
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
            if value.contains('"') {
                return None;
            }
            fields.push((value.to_owned(), false));
            text = tail;
        }
        if text.is_empty() {
            return (fields.len() == columns).then_some(fields);
        }
        text = text.strip_prefix(',')?;
    }
}

fn scalar(field: &(String, bool), data_type: DataType) -> Option<Value> {
    let (text, quoted) = field;
    let is_null = text == "null" && !quoted;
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
    Error::new("IMPORT_RECORD", "invalid typed source event")
}
