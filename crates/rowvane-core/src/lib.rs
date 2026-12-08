//! Deterministic types and relational machinery for RowVane.

#[cfg(test)]
extern crate self as rowvane_core;

pub mod bag;
pub mod canonical;
pub mod checkpoint;
pub mod database;
pub mod durable;
pub mod error;
pub mod journal;
pub mod limits;
mod memory;
pub mod operators;
mod paged_map;
pub mod privacy;
pub mod schema;
pub mod sql;
pub mod storage;
mod timestamp;
pub mod types;
pub mod window;

pub use error::{Error, Result};
pub use schema::{Column, Identifier, Schema};
pub use types::{DataType, Value};
pub type Row = Vec<Value>;

#[cfg(test)]
#[path = "../tests/crash_support/mod.rs"]
mod crash_support;
#[cfg(test)]
#[allow(dead_code)]
#[path = "../tests/oracle_support/mod.rs"]
mod oracle_support;

#[cfg(test)]
#[path = "../tests/storage_support/mod.rs"]
mod storage_model;
