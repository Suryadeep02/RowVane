use super::{
    Encoding, Records,
    records::{csv_null, invalid, read_csv_fields, scalar},
};
use rowvane_core::{
    Column, DataType, Error, Result, Schema, Value,
    durable::{DecimalU64, MAX_SOURCE_KEYS},
    schema::MAX_BASE_DECIMAL_PRECISION,
    types::{DecimalType, MAX_TEXT_BYTES},
};
use serde::Serialize;
use std::collections::{HashMap, HashSet, hash_map::Entry};

const MAX_KEY_ISSUES: usize = 20;

pub(super) struct CsvProfile {
    pub(super) rows: u64,
    pub(super) duplicate_keys: u64,
    pub(super) columns: Vec<ColumnProfile>,
    pub(super) key_issues: Vec<KeyIssue>,
    pub(super) key_issues_truncated: bool,
}

#[derive(Clone, Copy, Serialize)]
struct KeyPosition {
    line: DecimalU64,
    byte_offset: DecimalU64,
}

#[derive(Serialize)]
pub(super) struct KeyIssue {
    kind: &'static str,
    #[serde(flatten)]
    position: KeyPosition,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_occurrence: Option<KeyPosition>,
}

#[derive(Default)]
pub(super) struct ColumnProfile {
    pub(super) nulls: u64,
    pub(super) empty: u64,
    observed: u64,
    int64: bool,
    boolean: bool,
    timestamp: bool,
    decimal: Option<DecimalType>,
}

impl ColumnProfile {
    fn observe(&mut self, field: &(String, bool), key: bool) {
        if csv_null(field) {
            self.nulls += 1;
            return;
        }
        let first = self.observed == 0;
        self.observed += 1;
        self.empty += u64::from(field.0.is_empty());
        self.int64 = (first || self.int64) && scalar(field, DataType::Int64).is_some();
        if key {
            return;
        }
        self.boolean = (first || self.boolean) && scalar(field, DataType::Bool).is_some();
        self.timestamp = (first || self.timestamp) && Value::parse_timestamp_text(&field.0).is_ok();
        if first || self.decimal.is_some() {
            self.decimal = decimal(field).and_then(|candidate| {
                if first {
                    return Some(candidate);
                }
                let previous = self.decimal?;
                (previous.scale() == candidate.scale()).then_some(previous.max(candidate))
            });
        }
    }

    pub(super) fn column(&self, name: &rowvane_core::Identifier, key: bool) -> Column {
        let data_type = if self.int64 {
            DataType::Int64
        } else if self.boolean {
            DataType::Bool
        } else if self.timestamp {
            DataType::TimestampUtc
        } else if let Some(decimal) = self.decimal {
            DataType::Decimal(decimal)
        } else {
            DataType::Text
        };
        Column {
            name: name.clone(),
            data_type,
            nullable: !key && (self.nulls > 0 || self.observed == 0),
        }
    }
}

fn decimal(field: &(String, bool)) -> Option<DecimalType> {
    let digits = field.0.strip_prefix('-').unwrap_or(&field.0);
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let precision = u8::try_from(whole.len() + fraction.len()).ok()?;
    let scale = u8::try_from(fraction.len()).ok()?;
    if precision > MAX_BASE_DECIMAL_PRECISION {
        return None;
    }
    let kind = DecimalType::new(precision, scale).ok()?;
    scalar(field, DataType::Decimal(kind)).map(|_| kind)
}

pub(super) fn scan(bytes: &[u8], layout: Schema, include_key_issues: bool) -> Result<CsvProfile> {
    let primary = layout.primary_key();
    let width = layout.columns().len();
    let mut records = Records::new(bytes, Encoding::CsvSnapshot, layout)?;
    let mut columns = (0..width)
        .map(|_| ColumnProfile::default())
        .collect::<Vec<_>>();
    let mut keys = HashSet::new();
    let mut located_keys = HashMap::new();
    let mut rows = 0;
    let mut duplicate_keys = 0;
    let mut key_issues = Vec::new();
    let mut key_issues_truncated = false;
    while !records.done() {
        if rows >= MAX_SOURCE_KEYS as u64 {
            return Err(Error::new(
                "SNAPSHOT_PROFILE_LIMIT",
                "the CSV has more than 100,000 data rows",
            ));
        }
        let (line, byte) = (records.line, records.byte);
        let record = records.next()?.expect("remaining CSV input");
        let fields = read_csv_fields(record, width, true)
            .map_err(|error| invalid(line, byte, &error.message))?;
        for (index, field) in fields.into_iter().enumerate() {
            if field.0.len() > MAX_TEXT_BYTES {
                return Err(invalid(
                    line,
                    byte,
                    "a field exceeds the supported TEXT byte limit",
                ));
            }
            let key = index == primary;
            columns[index].observe(&field, key);
            if !key {
                continue;
            }
            if !include_key_issues {
                if !csv_null(&field) && !keys.insert(field.0) {
                    duplicate_keys += 1;
                }
                continue;
            }
            let position = KeyPosition {
                line: DecimalU64::new(line as u64),
                byte_offset: DecimalU64::new(byte as u64),
            };
            let (kind, first_occurrence) = if csv_null(&field) {
                ("null", None)
            } else {
                let empty = field.0.is_empty();
                match located_keys.entry(field.0) {
                    Entry::Occupied(entry) => {
                        duplicate_keys += 1;
                        (
                            if empty {
                                "empty_duplicate"
                            } else {
                                "duplicate"
                            },
                            Some(*entry.get()),
                        )
                    }
                    Entry::Vacant(entry) => {
                        entry.insert(position);
                        if !empty {
                            continue;
                        }
                        ("empty", None)
                    }
                }
            };
            if key_issues.len() < MAX_KEY_ISSUES {
                key_issues.push(KeyIssue {
                    kind,
                    position,
                    first_occurrence,
                });
            } else {
                key_issues_truncated = true;
            }
        }
        rows += 1;
    }
    Ok(CsvProfile {
        rows,
        duplicate_keys,
        columns,
        key_issues,
        key_issues_truncated,
    })
}
