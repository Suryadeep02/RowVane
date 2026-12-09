//! Version 1 canonical JSON. Object order is irrelevant; array order is significant.
pub(crate) mod metrics;
use crate::{Error, Result, Value};
use serde::{
    Deserializer,
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use std::{
    fmt,
    io::{self, Write},
};

const MAX_REQUEST_BYTES: usize = 1_048_576;
const MAX_CANONICAL_BYTES: usize = 8 * 1_048_576;
const MAX_DEPTH: usize = 32;
const MAX_NODES: usize = 200_000;
const JOURNAL_NODES: usize = 2_000_000;
const JOURNAL_BYTES: usize = crate::journal::MAX_FRAME_BYTES - 96;

struct Seed<'a> {
    depth: usize,
    nodes: &'a mut usize,
    node_limit: usize,
}

impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Json;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> std::result::Result<Json, D::Error> {
        *self.nodes += 1;
        if self.depth > MAX_DEPTH || *self.nodes > self.node_limit {
            return Err(de::Error::custom("JSON structural limit exceeded"));
        }
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Seed<'_> {
    type Value = Json;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bounded JSON without duplicate keys or floating numbers")
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> std::result::Result<Json, E> {
        Ok(Json::Bool(v))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Json, E> {
        Ok(Json::Null)
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Json, E> {
        Ok(v.into())
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Json, E> {
        Ok(v.into())
    }
    fn visit_f64<E: de::Error>(self, _v: f64) -> std::result::Result<Json, E> {
        Err(E::custom(
            "floating JSON number prohibited; use exact typed strings",
        ))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Json, E> {
        Ok(Json::String(v.into()))
    }
    fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Json, E> {
        Ok(Json::String(v))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Json, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(Seed {
            depth: self.depth + 1,
            nodes: &mut *self.nodes,
            node_limit: self.node_limit,
        })? {
            values.push(value);
        }
        Ok(Json::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Json, A::Error> {
        let mut values = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if values.contains_key(&key) {
                return Err(de::Error::custom("duplicate JSON key"));
            }
            let value = map.next_value_seed(Seed {
                depth: self.depth + 1,
                nodes: &mut *self.nodes,
                node_limit: self.node_limit,
            })?;
            values.insert(key, value);
        }
        Ok(Json::Object(values))
    }
}

pub fn parse_json(input: &str) -> Result<Json> {
    parse_json_with_byte_limit(input, MAX_REQUEST_BYTES)
}

/// Parse a document with the standard structural bounds and a caller-supplied byte bound.
pub fn parse_json_with_byte_limit(input: &str, byte_limit: usize) -> Result<Json> {
    parse_json_with_limits(input, byte_limit, MAX_NODES)
}

/// Parse duplicate-free JSON with caller-supplied byte and node limits.
pub fn parse_json_with_limits(input: &str, byte_limit: usize, node_limit: usize) -> Result<Json> {
    parse_bounded(input, byte_limit, node_limit)
}

fn parse_bounded(input: &str, byte_limit: usize, node_limit: usize) -> Result<Json> {
    if input.len() > byte_limit {
        return Err(Error::new(
            "LIMIT_EXCEEDED",
            "JSON exceeds its versioned byte bound",
        ));
    }
    let mut d = serde_json::Deserializer::from_str(input);
    let mut nodes = 0;
    let value = Seed {
        depth: 0,
        nodes: &mut nodes,
        node_limit,
    }
    .deserialize(&mut d)
    .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?;
    d.end()
        .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?;
    Ok(value)
}

struct Sink {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("canonical byte limit exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_json(
    value: &Json,
    out: &mut Sink,
    depth: usize,
    nodes: &mut usize,
    node_limit: usize,
) -> Result<()> {
    *nodes += 1;
    if depth > MAX_DEPTH || *nodes > node_limit {
        return Err(Error::new(
            "LIMIT_EXCEEDED",
            "canonical structural limit exceeded",
        ));
    }
    let io_err = |e: io::Error| Error::new("LIMIT_EXCEEDED", e.to_string());
    match value {
        Json::Number(n) if !n.is_i64() && !n.is_u64() => {
            return Err(Error::new(
                "INVALID_JSON",
                "floating JSON number prohibited",
            ));
        }
        Json::Array(values) => {
            out.write_all(b"[").map_err(io_err)?;
            for (i, v) in values.iter().enumerate() {
                if i > 0 {
                    out.write_all(b",").map_err(io_err)?;
                }
                write_json(v, out, depth + 1, nodes, node_limit)?;
            }
            out.write_all(b"]").map_err(io_err)?;
        }
        Json::Object(values) => {
            out.write_all(b"{").map_err(io_err)?;
            let mut fields: Vec<_> = values.iter().collect();
            fields.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (i, (key, v)) in fields.into_iter().enumerate() {
                if i > 0 {
                    out.write_all(b",").map_err(io_err)?;
                }
                serde_json::to_writer(&mut *out, key)
                    .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?;
                out.write_all(b":").map_err(io_err)?;
                write_json(v, out, depth + 1, nodes, node_limit)?;
            }
            out.write_all(b"}").map_err(io_err)?;
        }
        _ => serde_json::to_writer(out, value)
            .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?,
    }
    Ok(())
}

pub fn encode(value: &Json) -> Result<Vec<u8>> {
    encode_bounded(value, MAX_CANONICAL_BYTES, MAX_NODES)
}
fn encode_bounded(value: &Json, byte_limit: usize, node_limit: usize) -> Result<Vec<u8>> {
    let mut out = Sink {
        bytes: Vec::new(),
        limit: byte_limit,
    };
    write_json(value, &mut out, 0, &mut 0, node_limit)?;
    Ok(out.bytes)
}
pub(crate) fn parse_journal(input: &str) -> Result<Json> {
    parse_bounded(input, JOURNAL_BYTES, JOURNAL_NODES)
}
pub(crate) fn encode_journal(value: &Json) -> Result<Vec<u8>> {
    encode_bounded(value, JOURNAL_BYTES, JOURNAL_NODES)
}

pub fn row_bytes(row: &[Value]) -> Result<Vec<u8>> {
    let json = serde_json::to_value(row).map_err(|e| Error::new("INVALID_VALUE", e.to_string()))?;
    encode(&json)
}

pub fn fingerprint(value: &Json) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(encode(value)?)))
}
