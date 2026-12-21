mod arrangements;
mod catalog;
mod cold;
pub(crate) use cold::BeforeImages;
mod memory;
mod migration;
mod query_preview;
pub use query_preview::QueryPreview;
mod recorded_trace;
pub use recorded_trace::{RecordedTrace, TraceRecord};
mod report_impact;
pub(crate) use report_impact::ReportImpactCheck;
pub use report_impact::{ReportImpact, ReportImpactRow, ReportImpactRows, ReportImpactTarget};
mod restore;
pub use restore::ReconstructionWork;
pub(crate) use restore::{BuildRows, RestoreDatabase, VisitBaseRows};
mod rolling;
mod row_pages;
pub use row_pages::TableRows;
mod transaction;
mod view;
mod window;
use crate::{
    Column, Error, Identifier, Result, Row, Schema, Value,
    bag::Relation,
    limits::Limits,
    operators::{AggregateState, Arrangement},
    sql::{Catalog, Plan},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

pub const MAX_MUTATION_BATCH_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mutation {
    Insert { table_id: String, row: Row },
    Upsert { table_id: String, row: Row },
    Delete { table_id: String, key: Value },
}
impl Mutation {
    pub(crate) fn table_id(&self) -> &str {
        match self {
            Self::Insert { table_id, .. }
            | Self::Upsert { table_id, .. }
            | Self::Delete { table_id, .. } => table_id,
        }
    }
}
#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub expected_commit: Option<u64>,
    pub operations: Vec<Mutation>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogReceipt {
    pub id: String,
    pub commit: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ViewChangeReceipt {
    pub view_id: String,
    pub commit: u64,
    pub generation: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchReceipt {
    pub commit: u64,
    pub operation_count: usize,
    pub changed_key_count: usize,
    pub work_units: u64,
    pub staged_base_rows_copied: usize,
    pub staged_result_rows_copied: usize,
    pub staged_bytes_estimate: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub view_id: String,
    pub generation: u64,
    pub commit: u64,
    pub columns: Vec<Column>,
    pub result: Relation,
}
pub struct SnapshotRef<'a> {
    pub view_id: &'a str,
    pub generation: u64,
    pub commit: u64,
    pub columns: &'a [Column],
    pub result: &'a Relation,
}
impl SnapshotRef<'_> {
    pub fn estimated_owned_bytes(&self) -> u64 {
        crate::memory::columns(self.columns)
            .saturating_add(self.result.retained_bytes())
            .saturating_add((std::mem::size_of::<Snapshot>() + self.view_id.len()) as u64)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BaseSnapshot {
    pub id: String,
    pub name: Identifier,
    pub schema: Schema,
    pub rows: Vec<Row>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedChange {
    pub table_id: String,
    pub key: Value,
    pub before: Option<Row>,
    pub after: Option<Row>,
}
#[derive(Clone, Debug)]
pub struct PreparedBatch {
    base_commit: u64,
    base_token: Arc<()>,
    next: Database,
    receipt: BatchReceipt,
    changes: Vec<NormalizedChange>,
}
impl PreparedBatch {
    pub(crate) fn database(&self) -> &Database {
        &self.next
    }
    pub fn receipt(&self) -> &BatchReceipt {
        &self.receipt
    }
    pub fn changes(&self) -> &[NormalizedChange] {
        &self.changes
    }
}
#[derive(Debug)]
pub(crate) struct PreparedCatalog {
    base_commit: u64,
    base_token: Arc<()>,
    next: Database,
    receipt: CatalogReceipt,
    pub(crate) staged_bytes: u64,
    pub(crate) work_units: u64,
}
impl PreparedCatalog {
    pub(crate) fn database(&self) -> &Database {
        &self.next
    }
    pub(crate) fn receipt(&self) -> &CatalogReceipt {
        &self.receipt
    }
}
#[derive(Clone, Debug)]
struct Table {
    name: Identifier,
    schema: Schema,
    schema_version: u64,
    rows: TableRows,
    receipt: CatalogReceipt,
}
#[derive(Clone, Debug)]
struct View {
    name: Identifier,
    sql: String,
    original_sql: Option<String>,
    generation: u64,
    plan: Plan,
    result: Relation,
    aggregate: Option<AggregateState>,
    indexes: Option<(Arrangement, Arrangement)>,
    rolling: Option<Box<rolling::RollingRows>>,
    registration_receipt: Option<CatalogReceipt>,
}
#[derive(Clone, Debug)]
pub struct Database {
    limits: Limits,
    commit: u64,
    catalog: Catalog,
    tables: BTreeMap<String, Table>,
    views: BTreeMap<String, View>,
    window_frontiers: BTreeMap<String, i64>,
    rolling_clocks: BTreeMap<String, i64>,
    cold_rows: Option<Arc<BTreeMap<String, usize>>>,
    root: Arc<()>,
}

impl Database {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            commit: 0,
            catalog: Catalog::default(),
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
            window_frontiers: BTreeMap::new(),
            rolling_clocks: BTreeMap::new(),
            cold_rows: None,
            root: Arc::new(()),
        }
    }
    pub fn commit(&self) -> u64 {
        self.commit
    }
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }
    pub fn view_plan(&self, id: &str) -> Result<&Plan> {
        self.views
            .get(id)
            .map(|view| &view.plan)
            .ok_or_else(|| Error::new("UNKNOWN_VIEW", "view not found"))
    }
    pub fn table_rows(&self, id: &str) -> Result<&TableRows> {
        if self.cold_row_count(id).is_some() {
            return Err(Error::new(
                "COLD_STORAGE_REQUIRED",
                "disk-backed base rows require a storage reader",
            ));
        }
        self.tables
            .get(id)
            .map(|t| &t.rows)
            .ok_or_else(|| Error::new("UNKNOWN_TABLE", "table not found"))
    }
    pub fn table_row_count(&self, id: &str) -> Result<usize> {
        self.cold_row_count(id)
            .map_or_else(|| self.table_rows(id).map(TableRows::len), Ok)
    }
    pub fn base_snapshot(&self) -> Result<Vec<BaseSnapshot>> {
        if self.uses_cold_rows() {
            return Err(Error::new(
                "COLD_STORAGE_REQUIRED",
                "disk-backed base rows require a storage reader",
            ));
        }
        Ok(self
            .tables
            .iter()
            .map(|(id, t)| BaseSnapshot {
                id: id.clone(),
                name: t.name.clone(),
                schema: t.schema.clone(),
                rows: t.rows.values().cloned().collect(),
            })
            .collect())
    }
    pub fn snapshot_ref<'a>(&'a self, view_id: &'a str) -> Result<SnapshotRef<'a>> {
        let view = self
            .views
            .get(view_id)
            .ok_or_else(|| Error::new("UNKNOWN_VIEW", "view not found"))?;
        Ok(SnapshotRef {
            view_id,
            generation: view.generation,
            commit: self.commit,
            columns: &view.plan.output_schema,
            result: &view.result,
        })
    }
    pub fn snapshot(&self, view_id: &str) -> Result<Snapshot> {
        let borrowed = self.snapshot_ref(view_id)?;
        Ok(Snapshot {
            view_id: borrowed.view_id.into(),
            generation: borrowed.generation,
            commit: borrowed.commit,
            columns: borrowed.columns.to_vec(),
            result: borrowed.result.clone(),
        })
    }
}
