mod bind;
mod plan;
mod validate;
use crate::{Error, Identifier, Result, Schema};
pub use bind::bind;

pub const MAX_SQL_BYTES: usize = 32 * 1024;
pub use plan::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Catalog {
    pub tables: BTreeMap<Identifier, CatalogTable>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogTable {
    pub id: String,
    pub name: Identifier,
    pub schema: Schema,
}
