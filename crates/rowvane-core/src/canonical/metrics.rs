//! Allocation-free JSON sizing before an owned JSON tree is materialized.
//! Field ordering changes neither encoded length nor this conservative estimate.
use crate::{Error, Result};
use serde::Serialize;
use std::io::{self, Write};
#[derive(Clone, Copy)]
enum Container {
    Empty,
    Array,
    Object { key: bool },
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct JsonSize {
    pub bytes: usize,
    pub tree_bytes: u64,
}
impl JsonSize {
    // Account for tree conversion/deserialization overlap, growing canonical
    // output and serializer/unescape scratch. This is an estimate, not RSS.
    pub fn working_bytes(self) -> u64 {
        self.tree_bytes
            .saturating_mul(2)
            .saturating_add((self.bytes as u64).saturating_mul(4))
            .saturating_add(512)
    }
}
#[derive(Clone, Copy)]
enum Failure {
    Bytes,
    Memory,
    Structure,
}
struct Meter {
    size: JsonSize,
    byte_limit: usize,
    memory_limit: u64,
    node_limit: usize,
    nodes: usize,
    containers: [Container; 34],
    depth: usize,
    string: bool,
    escape: bool,
    primitive: bool,
    failure: Option<Failure>,
}
impl Meter {
    fn new(byte_limit: usize, memory_limit: u64) -> Self {
        Self {
            size: JsonSize {
                bytes: 0,
                tree_bytes: 0,
            },
            byte_limit,
            memory_limit,
            node_limit: 2_000_000,
            nodes: 0,
            containers: [Container::Empty; 34],
            depth: 0,
            string: false,
            escape: false,
            primitive: false,
            failure: None,
        }
    }
    fn fail(&mut self, failure: Failure) -> io::Error {
        self.failure = Some(failure);
        io::Error::other("bounded JSON preflight refused")
    }
    fn node(&mut self) -> io::Result<()> {
        self.nodes = self.nodes.saturating_add(1);
        if self.depth > 32 || self.nodes > self.node_limit {
            return Err(self.fail(Failure::Structure));
        }
        // Two slots cover vector geometric growth; map entries are extra below.
        self.size.tree_bytes = self.size.tree_bytes.saturating_add(64);
        Ok(())
    }
    fn check(&mut self) -> io::Result<()> {
        if self.size.working_bytes() > self.memory_limit {
            Err(self.fail(Failure::Memory))
        } else {
            Ok(())
        }
    }
    fn finish(self) -> Result<JsonSize> {
        match self.failure {
            Some(Failure::Bytes) => Err(Error::new(
                "FRAME_LIMIT",
                "encoded JSON exceeds its byte bound",
            )),
            Some(Failure::Memory) => Err(Error::new(
                "MEMORY_LIMIT",
                "JSON working representation exceeds staged byte estimate",
            )),
            Some(Failure::Structure) => Err(Error::new(
                "LIMIT_EXCEEDED",
                "JSON structural limit exceeded",
            )),
            None => Ok(self.size),
        }
    }
}
impl Write for Meter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.byte_limit.saturating_sub(self.size.bytes) {
            return Err(self.fail(Failure::Bytes));
        }
        self.size.bytes += bytes.len();
        for &byte in bytes {
            if self.string {
                // Decoded strings never exceed their encoded byte length.
                self.size.tree_bytes = self.size.tree_bytes.saturating_add(2);
                if self.escape {
                    self.escape = false;
                } else if byte == b'\\' {
                    self.escape = true;
                } else if byte == b'"' {
                    self.string = false;
                }
            } else {
                match byte {
                    b'"' => {
                        if matches!(self.containers[self.depth], Container::Object { key: true }) {
                            // BTree node/owned key and canonical field-sort space.
                            self.size.tree_bytes = self.size.tree_bytes.saturating_add(160);
                        } else {
                            self.node()?;
                        }
                        self.string = true;
                        self.primitive = false;
                    }
                    b'{' | b'[' => {
                        self.node()?;
                        if self.depth + 1 >= self.containers.len() {
                            return Err(self.fail(Failure::Structure));
                        }
                        self.depth += 1;
                        self.containers[self.depth] = if byte == b'{' {
                            Container::Object { key: true }
                        } else {
                            Container::Array
                        };
                        self.primitive = false;
                    }
                    b'}' | b']' => {
                        if self.depth > 0 {
                            self.depth -= 1;
                        }
                        self.primitive = false;
                    }
                    b':' => {
                        if let Container::Object { key } = &mut self.containers[self.depth] {
                            *key = false;
                        }
                        self.primitive = false;
                    }
                    b',' => {
                        if let Container::Object { key } = &mut self.containers[self.depth] {
                            *key = true;
                        }
                        self.primitive = false;
                    }
                    b' ' | b'\r' | b'\n' | b'\t' => {}
                    _ => {
                        if !self.primitive {
                            self.node()?;
                            self.primitive = true;
                        }
                    }
                }
            }
            self.check()?;
        }
        // Even a huge single serialized string is refused before allocation.
        self.check()?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub(crate) fn serialized<T: Serialize + ?Sized>(
    value: &T,
    byte_limit: usize,
    memory_limit: u64,
) -> Result<JsonSize> {
    let mut meter = Meter::new(byte_limit, memory_limit);
    if serde_json::to_writer(&mut meter, value).is_err() && meter.failure.is_none() {
        return Err(Error::new("INVALID_JSON", "cannot size typed JSON"));
    }
    meter.finish()
}
pub(crate) fn input(bytes: &[u8], memory_limit: u64) -> Result<JsonSize> {
    let mut meter = Meter::new(crate::journal::MAX_FRAME_BYTES - 96, memory_limit);
    let _ = meter.write_all(bytes);
    meter.finish()
}
