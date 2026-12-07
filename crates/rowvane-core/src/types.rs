use crate::{Error, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeStruct};
use std::str::FromStr;

pub const MAX_TEXT_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DataType {
    Int64,
    Int128,
    Text,
    Bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum Value {
    Int64(Option<i64>),
    Int128(Option<i128>),
    Text(Option<String>),
    Bool(Option<bool>),
}

impl Value {
    pub(crate) fn typed_null(data_type: DataType) -> Self {
        match data_type {
            DataType::Int64 => Self::Int64(None),
            DataType::Int128 => Self::Int128(None),
            DataType::Text => Self::Text(None),
            DataType::Bool => Self::Bool(None),
        }
    }

    pub fn parse_int64(input: &str) -> Result<Self> {
        parse_integer(input).map(|v| Self::Int64(Some(v)))
    }
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Int64(_) => DataType::Int64,
            Self::Int128(_) => DataType::Int128,
            Self::Text(_) => DataType::Text,
            Self::Bool(_) => DataType::Bool,
        }
    }
    pub fn is_null(&self) -> bool {
        match self {
            Self::Int64(v) => v.is_none(),
            Self::Int128(v) => v.is_none(),
            Self::Text(v) => v.is_none(),
            Self::Bool(v) => v.is_none(),
        }
    }
    pub fn validate(&self) -> Result<()> {
        if let Self::Text(Some(v)) = self
            && v.len() > MAX_TEXT_BYTES
        {
            return Err(Error::new(
                "LIMIT_EXCEEDED",
                "TEXT exceeds 16384 UTF-8 bytes",
            ));
        }
        Ok(())
    }
}

pub(crate) fn parse_integer<T: FromStr>(input: &str) -> Result<T> {
    let digits = input.strip_prefix('-').unwrap_or(input);
    let canonical = input == "0"
        || (!digits.is_empty()
            && digits.as_bytes()[0] != b'0'
            && digits.bytes().all(|b| b.is_ascii_digit()));
    if !canonical {
        return Err(Error::new(
            "INVALID_INTEGER",
            "expected a canonical decimal integer string",
        ));
    }
    input
        .parse()
        .map_err(|_| Error::new("NUMERIC_OVERFLOW", "integer outside declared range"))
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.validate().map_err(serde::ser::Error::custom)?;
        let mut state = serializer.serialize_struct("Value", 2)?;
        state.serialize_field("type", &self.data_type())?;
        match self {
            Self::Int64(v) => state.serialize_field("value", &v.map(|v| v.to_string()))?,
            Self::Int128(v) => state.serialize_field("value", &v.map(|v| v.to_string()))?,
            Self::Text(v) => state.serialize_field("value", v)?,
            Self::Bool(v) => state.serialize_field("value", v)?,
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(rename = "type")]
            kind: DataType,
            value: serde_json::Value,
        }
        let wire = Wire::deserialize(deserializer)?;
        let value =
            if wire.value.is_null() {
                match wire.kind {
                    DataType::Int64 => Self::Int64(None),
                    DataType::Int128 => Self::Int128(None),
                    DataType::Text => Self::Text(None),
                    DataType::Bool => Self::Bool(None),
                }
            } else {
                match wire.kind {
                    DataType::Int64 => Self::Int64(Some(
                        parse_integer(wire.value.as_str().ok_or_else(|| {
                            serde::de::Error::custom("INT64 requires a decimal string")
                        })?)
                        .map_err(serde::de::Error::custom)?,
                    )),
                    DataType::Int128 => Self::Int128(Some(
                        parse_integer(wire.value.as_str().ok_or_else(|| {
                            serde::de::Error::custom("INT128 requires a decimal string")
                        })?)
                        .map_err(serde::de::Error::custom)?,
                    )),
                    DataType::Text => Self::Text(Some(
                        wire.value
                            .as_str()
                            .ok_or_else(|| serde::de::Error::custom("TEXT requires a string"))?
                            .into(),
                    )),
                    DataType::Bool => Self::Bool(Some(wire.value.as_bool().ok_or_else(|| {
                        serde::de::Error::custom("BOOLEAN requires a JSON boolean")
                    })?)),
                }
            };
        value.validate().map_err(serde::de::Error::custom)?;
        Ok(value)
    }
}
