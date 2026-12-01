//! Derived, nonauthoritative exact encoded-length accounting. Hashes are made
//! only for actual checkpoints; admission visits changed records, not results.
use super::*;
use crate::{
    Error, Result, canonical,
    durable::{CatalogDefinition, CheckpointSource, DurableState, PreparedTransition, Transition},
};
use std::collections::BTreeMap;
#[derive(Clone, Debug)]
pub(crate) struct CheckpointSize {
    cut: u64,
    payload_bytes: u64,
    catalogs: u64,
    producers: BTreeMap<Id, u64>,
    tables: BTreeMap<Id, u64>,
}
fn drift() -> Error {
    Error::new(
        "INVARIANT_VIOLATION",
        "checkpoint size accounting differs from published records",
    )
}
fn length<T: Serialize + ?Sized>(value: &T, budget: u64) -> Result<u64> {
    Ok(canonical::metrics::serialized(value, format::CAP, budget)?.bytes as u64)
}
impl CheckpointSize {
    pub fn estimated_bytes(&self) -> u64 {
        512u64
            .saturating_add(((self.producers.len() + self.tables.len()) as u64).saturating_mul(256))
    }
    fn preflight(producers: usize, tables: usize, budget: u64) -> Result<()> {
        if 4096u64.saturating_add(((producers + tables) as u64).saturating_mul(768)) > budget {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "checkpoint size metadata exceeds staging estimate",
            ));
        }
        Ok(())
    }
    pub fn new(state: &DurableState, budget: u64) -> Result<Self> {
        let source = state.checkpoint_source();
        Self::preflight(
            source.checkpoint_producers().count(),
            source.checkpoint_tables().count(),
            budget,
        )?;
        let mut result = Self {
            cut: source.commit(),
            payload_bytes: 0,
            catalogs: 0,
            producers: BTreeMap::new(),
            tables: BTreeMap::new(),
        };
        for record in source.checkpoint_catalog(budget)? {
            result.add(length(record, budget)?)?;
            result.catalogs += 1;
        }
        for producer in source.checkpoint_producers() {
            let n = length(&producer, budget)?;
            result.add(n)?;
            result.producers.insert(producer.producer_id.clone(), n);
        }
        for (table, rows) in source.checkpoint_tables() {
            let id = Id::new(table)?;
            for (key, row) in rows {
                result.add(length(
                    &RowRef {
                        table_id: &id,
                        key,
                        values: row,
                    },
                    budget,
                )?)?;
            }
            result.tables.insert(id, rows.len() as u64);
        }
        result.bytes(budget)?;
        Ok(result)
    }
    fn add(&mut self, n: u64) -> Result<()> {
        self.payload_bytes = self.payload_bytes.checked_add(n).ok_or_else(drift)?;
        Ok(())
    }
    fn subtract(&mut self, n: u64) -> Result<()> {
        self.payload_bytes = self.payload_bytes.checked_sub(n).ok_or_else(drift)?;
        Ok(())
    }
    fn replace_producer(
        &mut self,
        source: CheckpointSource<'_>,
        id: &Id,
        budget: u64,
    ) -> Result<()> {
        let producer = source
            .checkpoint_producers()
            .find(|p| p.producer_id == id)
            .ok_or_else(drift)?;
        let n = length(&producer, budget)?;
        if let Some(old) = self.producers.insert(id.clone(), n) {
            self.subtract(old)?;
        }
        self.add(n)
    }
    pub fn candidate(&self, candidate: &PreparedTransition, budget: u64) -> Result<Self> {
        // This copy contains only per-table counts and per-producer lengths.
        Self::preflight(self.producers.len() + 1, self.tables.len() + 1, budget)?;
        let mut next = self.clone();
        next.cut = candidate.receipt().commit();
        match candidate.transition() {
            Transition::Catalog(payload) => {
                next.add(length(candidate.transition(), budget)?)?;
                next.catalogs = next.catalogs.checked_add(1).ok_or_else(drift)?;
                if matches!(payload.definition, CatalogDefinition::Table(_)) {
                    next.tables.insert(payload.catalog_id.clone(), 0);
                }
            }
            Transition::ProducerRegistration(payload) => {
                next.replace_producer(candidate.checkpoint_source(), &payload.producer_id, budget)?
            }
            Transition::DataBatch(payload) => {
                for change in &payload.changes {
                    if let Some(row) = &change.before {
                        next.subtract(length(
                            &RowRef {
                                table_id: &change.table_id,
                                key: &change.key,
                                values: row,
                            },
                            budget,
                        )?)?;
                    }
                    if let Some(row) = &change.after {
                        next.add(length(
                            &RowRef {
                                table_id: &change.table_id,
                                key: &change.key,
                                values: row,
                            },
                            budget,
                        )?)?;
                    }
                    let count = next.tables.get_mut(&change.table_id).ok_or_else(drift)?;
                    *count = count
                        .checked_sub(u64::from(change.before.is_some()))
                        .and_then(|n| n.checked_add(u64::from(change.after.is_some())))
                        .ok_or_else(drift)?;
                }
                next.replace_producer(candidate.checkpoint_source(), &payload.producer_id, budget)?;
            }
            Transition::ViewLifecycle(_) => return Err(drift()),
        }
        next.bytes(budget)?;
        Ok(next)
    }
    pub fn bytes(&self, budget: u64) -> Result<u64> {
        Self::preflight(self.producers.len(), self.tables.len(), budget)?;
        let rows = self
            .tables
            .values()
            .try_fold(0u64, |n, count| n.checked_add(*count).ok_or_else(drift))?;
        let records = self
            .catalogs
            .checked_add(self.producers.len() as u64)
            .and_then(|n| n.checked_add(rows))
            .and_then(|n| n.checked_add(1))
            .ok_or_else(drift)?;
        let end = End {
            commit: DecimalU64::new(self.cut),
            catalog_records: DecimalU64::new(self.catalogs),
            producer_records: DecimalU64::new(self.producers.len() as u64),
            row_records: DecimalU64::new(rows),
            records: DecimalU64::new(records),
            table_rows: self
                .tables
                .iter()
                .map(|(id, count)| TableRows {
                    table_id: id.clone(),
                    rows: DecimalU64::new(*count),
                })
                .collect(),
            logical_sha256: "0".repeat(64),
            derived_sha256: "0".repeat(64),
        };
        self.payload_bytes
            .checked_add(length(&end, budget)?)
            .and_then(|n| {
                records
                    .checked_mul(48)
                    .and_then(|overhead| n.checked_add(overhead))
            })
            .and_then(|n| n.checked_add(64))
            .ok_or_else(drift)
    }
}
