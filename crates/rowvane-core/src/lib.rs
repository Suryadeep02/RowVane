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
pub mod schema;
pub mod sql;
pub mod storage;
pub mod types;

pub use error::{Error, Result};
pub use schema::{Column, Identifier, Schema};
pub use types::{DataType, Value};
pub type Row = Vec<Value>;
