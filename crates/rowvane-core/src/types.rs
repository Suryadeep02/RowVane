use crate::{Error, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeStruct};
use std::fmt;
use std::str::FromStr;

pub const MAX_TEXT_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum DataType {
    Int64,
    Int128,
    Text,
    Bool,
    Decimal(DecimalType),
    TimestampUtc,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct DecimalType {
    precision: u8,
    scale: u8,
}

impl DecimalType {
    pub fn new(precision: u8, scale: u8) -> Result<Self> {
        if precision == 0 || precision > 38 || scale > 9 || scale > precision {
            return Err(Error::new(
                "INVALID_DECIMAL_TYPE",
                "invalid decimal precision or scale",
            ));
        }
        Ok(Self { precision, scale })
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn scale(self) -> u8 {
        self.scale
    }

    pub fn check(self, unscaled: i128) -> Result<()> {
        if unscaled.unsigned_abs() >= 10u128.pow(self.precision.into()) {
            return Err(Error::new(
                "NUMERIC_OVERFLOW",
                "decimal outside declared precision",
            ));
        }
        Ok(())
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int64 => formatter.write_str("int64"),
            Self::Int128 => formatter.write_str("int128"),
            Self::Text => formatter.write_str("text"),
            Self::Bool => formatter.write_str("bool"),
            Self::Decimal(kind) => write!(formatter, "decimal({},{})", kind.precision, kind.scale),
            Self::TimestampUtc => formatter.write_str("timestamp_utc"),
        }
    }
}

impl FromStr for DataType {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        Ok(match input {
            "int64" => Self::Int64,
            "int128" => Self::Int128,
            "text" => Self::Text,
            "bool" => Self::Bool,
            "timestamp_utc" => Self::TimestampUtc,
            _ => {
                let (precision, scale) = input
                    .strip_prefix("decimal(")
                    .and_then(|value| value.strip_suffix(')'))
                    .and_then(|value| value.split_once(','))
                    .ok_or_else(|| Error::new("INVALID_TYPE", "unknown scalar type"))?;
                Self::Decimal(DecimalType::new(
                    parse_integer(precision)?,
                    parse_integer(scale)?,
                )?)
            }
        })
    }
}

impl Serialize for DataType {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for DataType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum Value {
    Int64(Option<i64>),
    Int128(Option<i128>),
    Text(Option<String>),
    Bool(Option<bool>),
    Decimal(DecimalType, Option<i128>),
    TimestampUtc(Option<i64>),
}

impl Value {
    pub(crate) fn typed_null(data_type: DataType) -> Self {
        match data_type {
            DataType::Int64 => Self::Int64(None),
            DataType::Int128 => Self::Int128(None),
            DataType::Text => Self::Text(None),
            DataType::Bool => Self::Bool(None),
            DataType::Decimal(kind) => Self::Decimal(kind, None),
            DataType::TimestampUtc => Self::TimestampUtc(None),
        }
    }

    pub fn parse_int64(input: &str) -> Result<Self> {
        parse_integer(input).map(|v| Self::Int64(Some(v)))
    }

    pub fn parse_timestamp_utc(input: &str) -> Result<Self> {
        parse_integer(input).map(|v| Self::TimestampUtc(Some(v)))
    }

    pub fn parse_timestamp_text(input: &str) -> Result<Self> {
        crate::timestamp::parse(input)
            .map(|micros| Self::TimestampUtc(Some(micros)))
            .ok_or_else(|| {
                Error::new(
                    "INVALID_TIMESTAMP",
                    "expected an ISO 8601 timestamp with an explicit offset",
                )
            })
    }

    pub fn parse_decimal(kind: DecimalType, input: &str) -> Result<Self> {
        let invalid = || {
            Error::new(
                "INVALID_DECIMAL",
                "expected a canonical fixed-scale decimal string",
            )
        };
        let negative = input.starts_with('-');
        let digits = input.strip_prefix('-').unwrap_or(input);
        let (whole, fraction) = if kind.scale == 0 {
            (digits, "")
        } else {
            digits.split_once('.').ok_or_else(invalid)?
        };
        if whole.is_empty()
            || (whole.len() > 1 && whole.starts_with('0'))
            || fraction.len() != usize::from(kind.scale)
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|digit| digit.is_ascii_digit())
        {
            return Err(invalid());
        }
        let mut value = 0i128;
        for digit in whole.bytes().chain(fraction.bytes()) {
            value = value
                .checked_mul(10)
                .and_then(|value| value.checked_add(i128::from(digit - b'0')))
                .ok_or_else(|| {
                    Error::new("NUMERIC_OVERFLOW", "decimal outside declared precision")
                })?;
        }
        if negative && value == 0 {
            return Err(invalid());
        }
        kind.check(value)?;
        Ok(Self::Decimal(
            kind,
            Some(if negative { -value } else { value }),
        ))
    }
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Int64(_) => DataType::Int64,
            Self::Int128(_) => DataType::Int128,
            Self::Text(_) => DataType::Text,
            Self::Bool(_) => DataType::Bool,
            Self::Decimal(kind, _) => DataType::Decimal(*kind),
            Self::TimestampUtc(_) => DataType::TimestampUtc,
        }
    }
    pub fn is_null(&self) -> bool {
        match self {
            Self::Int64(v) => v.is_none(),
            Self::Int128(v) => v.is_none(),
            Self::Text(v) => v.is_none(),
            Self::Bool(v) => v.is_none(),
            Self::Decimal(_, v) => v.is_none(),
            Self::TimestampUtc(v) => v.is_none(),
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
        if let Self::Decimal(kind, Some(unscaled)) = self {
            kind.check(*unscaled)?;
        }
        Ok(())
    }
}

fn decimal_string(kind: DecimalType, value: i128) -> String {
    if kind.scale == 0 {
        return value.to_string();
    }
    let sign = if value < 0 { "-" } else { "" };
    let factor = 10u128.pow(kind.scale.into());
    let magnitude = value.unsigned_abs();
    let whole = magnitude / factor;
    let fraction = magnitude % factor;
    format!(
        "{sign}{whole}.{fraction:0width$}",
        width = usize::from(kind.scale)
    )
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
            Self::Int64(v) | Self::TimestampUtc(v) => {
                state.serialize_field("value", &v.map(|v| v.to_string()))?
            }
            Self::Int128(v) => state.serialize_field("value", &v.map(|v| v.to_string()))?,
            Self::Text(v) => state.serialize_field("value", v)?,
            Self::Bool(v) => state.serialize_field("value", v)?,
            Self::Decimal(kind, v) => {
                state.serialize_field("value", &v.map(|value| decimal_string(*kind, value)))?
            }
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
                Self::typed_null(wire.kind)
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
                    DataType::Decimal(kind) => Self::parse_decimal(
                        kind,
                        wire.value.as_str().ok_or_else(|| {
                            serde::de::Error::custom("DECIMAL requires a fixed-scale string")
                        })?,
                    )
                    .map_err(serde::de::Error::custom)?,
                    DataType::TimestampUtc => {
                        Self::parse_timestamp_utc(wire.value.as_str().ok_or_else(|| {
                            serde::de::Error::custom("TIMESTAMP_UTC requires a microsecond string")
                        })?)
                        .map_err(serde::de::Error::custom)?
                    }
                }
            };
        value.validate().map_err(serde::de::Error::custom)?;
        Ok(value)
    }
}
