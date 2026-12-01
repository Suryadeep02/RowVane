use super::NormalizedChange;
use crate::{Row, Value, bag::Delta, durable::DecimalU64, memory, operators::JoinProbe};
use serde::{Serialize, Serializer};

const MAX_RECORDS: usize = 256;
const RECORD_BYTES: u64 = 65_536 - 256;

#[derive(Debug, Serialize)]
pub struct RecordedTrace {
    pub base_commit: DecimalU64,
    pub records: Vec<TraceRecord>,
    pub omitted_records: DecimalU64,
}

#[derive(Debug, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum TraceRecord {
    SourceChange {
        table_id: String,
        key: Value,
        before: Option<Row>,
        after: Option<Row>,
    },
    JoinProbe {
        view_id: String,
        arrangement: &'static str,
        key: Value,
        matched_distinct_rows: DecimalU64,
    },
    RowDelta {
        view_id: String,
        operator: &'static str,
        row: Row,
        #[serde(serialize_with = "signed_string")]
        weight: i128,
    },
}

fn signed_string<S: Serializer>(
    weight: &i128,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&weight.to_string())
}

pub(super) struct TraceBuilder {
    trace: RecordedTrace,
    remaining: u64,
}

impl TraceBuilder {
    pub(super) fn new(commit: u64) -> Self {
        Self {
            trace: RecordedTrace {
                base_commit: DecimalU64::new(commit),
                records: Vec::new(),
                omitted_records: DecimalU64::new(0),
            },
            remaining: RECORD_BYTES,
        }
    }

    pub(super) fn finish(self) -> RecordedTrace {
        self.trace
    }

    fn record(&mut self, estimate: impl FnOnce() -> u64, value: impl FnOnce() -> TraceRecord) {
        if self.trace.records.len() < MAX_RECORDS {
            let bytes = 256u64.saturating_add(estimate().saturating_mul(6));
            if bytes <= self.remaining {
                self.remaining -= bytes;
                self.trace.records.push(value());
                return;
            }
        }
        self.trace.omitted_records =
            DecimalU64::new(self.trace.omitted_records.get().saturating_add(1));
    }

    pub(super) fn source(&mut self, change: &NormalizedChange) {
        self.record(
            || {
                (change.table_id.len() as u64)
                    .saturating_add(memory::value(&change.key))
                    .saturating_add(change.before.as_ref().map_or(0, memory::row))
                    .saturating_add(change.after.as_ref().map_or(0, memory::row))
            },
            || TraceRecord::SourceChange {
                table_id: change.table_id.clone(),
                key: change.key.clone(),
                before: change.before.clone(),
                after: change.after.clone(),
            },
        );
    }

    pub(super) fn probe(&mut self, view_id: &str, probe: JoinProbe<'_>) {
        self.record(
            || (view_id.len() as u64).saturating_add(memory::value(probe.key)),
            || TraceRecord::JoinProbe {
                view_id: view_id.into(),
                arrangement: probe.arrangement,
                key: probe.key.clone(),
                matched_distinct_rows: DecimalU64::new(probe.matched_distinct_rows as u64),
            },
        );
    }

    pub(super) fn delta(&mut self, view_id: &str, operator: &'static str, delta: &Delta) {
        for (row, weight) in delta.iter() {
            self.record(
                || (view_id.len() as u64).saturating_add(memory::row(row)),
                || TraceRecord::RowDelta {
                    view_id: view_id.into(),
                    operator,
                    row: row.clone(),
                    weight: *weight,
                },
            );
        }
    }
}
