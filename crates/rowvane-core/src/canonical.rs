//! Version 1 canonical JSON. Object order is irrelevant; array order is significant.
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

struct Seed<'a> {
    depth: usize,
    nodes: &'a mut usize,
}

impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Json;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> std::result::Result<Json, D::Error> {
        *self.nodes += 1;
        if self.depth > MAX_DEPTH || *self.nodes > MAX_NODES {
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
            })?;
            values.insert(key, value);
        }
        Ok(Json::Object(values))
    }
}

pub fn parse_json(input: &str) -> Result<Json> {
    if input.len() > MAX_REQUEST_BYTES {
        return Err(Error::new("LIMIT_EXCEEDED", "JSON request exceeds 1 MiB"));
    }
    let mut d = serde_json::Deserializer::from_str(input);
    let mut nodes = 0;
    let value = Seed {
        depth: 0,
        nodes: &mut nodes,
    }
    .deserialize(&mut d)
    .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?;
    d.end()
        .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?;
    Ok(value)
}

struct Sink(Vec<u8>);
impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_CANONICAL_BYTES.saturating_sub(self.0.len()) {
            return Err(io::Error::other("canonical byte limit exceeded"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_json(value: &Json, out: &mut Sink, depth: usize, nodes: &mut usize) -> Result<()> {
    *nodes += 1;
    if depth > MAX_DEPTH || *nodes > MAX_NODES {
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
                write_json(v, out, depth + 1, nodes)?;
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
                write_json(v, out, depth + 1, nodes)?;
            }
            out.write_all(b"}").map_err(io_err)?;
        }
        _ => serde_json::to_writer(out, value)
            .map_err(|e| Error::new("INVALID_JSON", e.to_string()))?,
    }
    Ok(())
}

pub fn encode(value: &Json) -> Result<Vec<u8>> {
    let mut out = Sink(Vec::new());
    write_json(value, &mut out, 0, &mut 0)?;
    Ok(out.0)
}

pub fn row_bytes(row: &[Value]) -> Result<Vec<u8>> {
    let json = serde_json::to_value(row).map_err(|e| Error::new("INVALID_VALUE", e.to_string()))?;
    encode(&json)
}

pub fn fingerprint(value: &Json) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(encode(value)?)))
}
