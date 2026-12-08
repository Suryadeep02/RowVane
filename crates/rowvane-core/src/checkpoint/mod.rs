mod decode;
mod digest;
mod encode;
mod format;
use crate::{
    Row, Value,
    durable::{DecimalU64, Id},
};
pub use decode::read_checkpoint;
pub(crate) use decode::{ReadSegmentRows, read_checkpoint_with_root, read_segment_index};
mod size;
pub(crate) use encode::write_checkpoint_with_root;
pub use encode::{measure_checkpoint, write_checkpoint};
use serde::{Deserialize, Serialize};
pub(crate) use size::CheckpointSize;
#[derive(Clone, Copy, Debug)]
pub struct CheckpointBudget {
    pub max_staged_bytes: u64,
}
impl Default for CheckpointBudget {
    fn default() -> Self {
        Self {
            max_staged_bytes: 256 * 1_048_576,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointSummary {
    pub cut: u64,
    pub bytes: u64,
    pub records: u64,
    pub rows: u64,
    pub logical_sha256: String,
    pub derived_sha256: String,
    pub file_sha256: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableRows {
    table_id: Id,
    rows: DecimalU64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct End {
    commit: DecimalU64,
    catalog_records: DecimalU64,
    producer_records: DecimalU64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    slot_records: Option<DecimalU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_records: Option<DecimalU64>,
    row_records: DecimalU64,
    records: DecimalU64,
    table_rows: Vec<TableRows>,
    logical_sha256: String,
    derived_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    segment_root: Option<serde_json::Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRow {
    table_id: Id,
    key: Value,
    values: Row,
}
#[derive(Serialize)]
struct RowRef<'a> {
    table_id: &'a Id,
    key: &'a Value,
    values: &'a Row,
}
