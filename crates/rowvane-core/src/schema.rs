use crate::{DataType, Error, Result, Value};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeSet;

pub const MAX_BASE_DECIMAL_PRECISION: u8 = 28;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
#[serde(transparent)]
pub struct Identifier(String);

impl Identifier {
    pub fn new(name: &str, quoted: bool) -> Result<Self> {
        if name.is_empty() || name.contains('\0') {
            return Err(Error::new(
                "INVALID_IDENTIFIER",
                "identifier must be nonempty without NUL",
            ));
        }
        if quoted {
            return Ok(Self(name.into()));
        }
        let mut bytes = name.bytes();
        if !bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(Error::new(
                "INVALID_IDENTIFIER",
                "unquoted identifier must use ASCII letters, digits or underscore",
            ));
        }
        Ok(Self(name.to_ascii_lowercase()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for Identifier {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::new(&name, true).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: Identifier,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Schema {
    columns: Vec<Column>,
    primary_key: usize,
}

impl Schema {
    pub fn new(columns: Vec<Column>, primary_key: usize) -> Result<Self> {
        let key = columns
            .get(primary_key)
            .ok_or_else(|| Error::new("INVALID_SCHEMA", "primary key column missing"))?;
        if key.nullable || !matches!(key.data_type, DataType::Int64 | DataType::Text) {
            return Err(Error::new(
                "INVALID_SCHEMA",
                "primary key must be NOT NULL INT64 or TEXT",
            ));
        }
        let mut names = BTreeSet::new();
        for column in &columns {
            if !names.insert(&column.name) {
                return Err(Error::new(
                    "DUPLICATE_COLUMN",
                    "duplicate normalized column name",
                ));
            }
            if column.data_type == DataType::Int128 {
                return Err(Error::new("INVALID_SCHEMA", "INT128 is result-only"));
            }
            if let DataType::Decimal(kind) = column.data_type
                && kind.precision() > MAX_BASE_DECIMAL_PRECISION
            {
                return Err(Error::new(
                    "INVALID_SCHEMA",
                    "base DECIMAL precision cannot exceed 28",
                ));
            }
        }
        Ok(Self {
            columns,
            primary_key,
        })
    }
    pub fn validate(&self, row: &[Value]) -> Result<()> {
        if row.len() != self.columns.len() {
            return Err(Error::new("ROW_SHAPE", "row width differs from schema"));
        }
        for (value, column) in row.iter().zip(&self.columns) {
            if value.data_type() != column.data_type {
                return Err(Error::new(
                    "TYPE_MISMATCH",
                    format!("column {} has wrong type", column.name.as_str()),
                ));
            }
            if value.is_null() && !column.nullable {
                return Err(Error::new(
                    "NULL_VIOLATION",
                    format!("column {} is NOT NULL", column.name.as_str()),
                ));
            }
            value.validate()?;
        }
        Ok(())
    }
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }
    pub fn primary_key(&self) -> usize {
        self.primary_key
    }
}

impl<'de> Deserialize<'de> for Schema {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            columns: Vec<Column>,
            primary_key: usize,
        }
        let wire = Wire::deserialize(deserializer)?;
        Self::new(wire.columns, wire.primary_key).map_err(serde::de::Error::custom)
    }
}
