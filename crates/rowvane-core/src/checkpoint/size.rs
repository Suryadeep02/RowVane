//! Derived, nonauthoritative exact encoded-length accounting. Hashes are made
//! only for actual checkpoints; admission visits changed records, not results.
use super::*;
use crate::{
    Error, Result, canonical,
    durable::{
        CatalogDefinition, CheckpointSource, DurableState, PreparedTransition, Transition,
        ViewLifecycleRequest,
    },
};
use std::collections::BTreeMap;
#[derive(Clone, Debug)]
pub(crate) struct CheckpointSize {
    cut: u64,
    payload_bytes: u64,
    catalogs: u64,
    replacements: BTreeMap<Id, u64>,
    producers: BTreeMap<Id, u64>,
    slots: BTreeMap<u8, u64>,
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
        512u64.saturating_add(
            ((self.producers.len() + self.tables.len() + self.replacements.len() + self.slots.len()) as u64)
                .saturating_mul(256),
        )
    }
    fn preflight(entries: usize, budget: u64) -> Result<()> {
        if 4096u64.saturating_add((entries as u64).saturating_mul(768)) > budget {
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
            source.checkpoint_producers().count()
                + source.checkpoint_tables().count()
                + source.checkpoint_slots().len()
                + source.replacement_count(),
            budget,
        )?;
        let mut result = Self {
            cut: source.commit(),
            payload_bytes: 0,
            catalogs: 0,
            replacements: BTreeMap::new(),
            producers: BTreeMap::new(),
            slots: BTreeMap::new(),
            tables: BTreeMap::new(),
        };
        for record in source.checkpoint_catalog(budget)? {
            result.add_catalog(record, budget)?;
        }
        for producer in source.checkpoint_producers() {
            let n = length(&producer, budget)?;
            result.add(n)?;
            result.producers.insert(producer.producer_id.clone(), n);
        }
        for slot in source.checkpoint_slots() {
            let n = length(slot, budget)?;
            result.add(n)?;
            result.slots.insert(slot.receipt.key.slot, n);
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
    fn add_catalog(&mut self, record: &Transition, budget: u64) -> Result<()> {
        let n = length(record, budget)?;
        let prior = match record {
            Transition::ViewLifecycle(payload)
                if matches!(payload.request, ViewLifecycleRequest::Replace(_)) =>
            {
                self.replacements.insert(payload.receipt.view_id.clone(), n)
            }
            _ => None,
        };
        if let Some(previous) = prior {
            self.subtract(previous)?;
        } else {
            self.catalogs = self.catalogs.checked_add(1).ok_or_else(drift)?;
        }
        self.add(n)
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
        // This copy contains only per-table counts and retained record lengths.
        let adds_replacement = matches!(candidate.transition(), Transition::ViewLifecycle(payload)
            if matches!(payload.request, ViewLifecycleRequest::Replace(_)) && !self.replacements.contains_key(&payload.receipt.view_id));
        Self::preflight(
            self.producers.len()
                + self.tables.len()
                + self.replacements.len()
                + self.slots.len()
                + 2
                + usize::from(adds_replacement),
            budget,
        )?;
        let mut next = self.clone();
        next.cut = candidate.receipt().commit();
        match candidate.transition() {
            Transition::Catalog(payload) => {
                next.add_catalog(candidate.transition(), budget)?;
                if matches!(payload.definition, CatalogDefinition::Table(_)) {
                    next.tables.insert(payload.catalog_id.clone(), 0);
                }
            }
            Transition::ProducerRegistration(payload) => {
                next.replace_producer(candidate.checkpoint_source(), &payload.producer_id, budget)?
            }
            Transition::ProducerSlot(payload) => {
                let n = length(payload.as_ref(), budget)?;
                if let Some(old) = next.slots.insert(payload.receipt.key.slot, n) {
                    next.subtract(old)?;
                }
                next.add(n)?;
                if payload.receipt.active {
                    next.replace_producer(
                        candidate.checkpoint_source(),
                        &payload.receipt.producer_id,
                        budget,
                    )?;
                } else {
                    let old = next
                        .producers
                        .remove(&payload.receipt.producer_id)
                        .ok_or_else(drift)?;
                    next.subtract(old)?;
                }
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
            Transition::ViewLifecycle(_) => next.add_catalog(candidate.transition(), budget)?,
        }
        next.bytes(budget)?;
        Ok(next)
    }
    pub fn bytes(&self, budget: u64) -> Result<u64> {
        Self::preflight(
            self.producers.len() + self.tables.len() + self.replacements.len() + self.slots.len(),
            budget,
        )?;
        let rows = self
            .tables
            .values()
            .try_fold(0u64, |n, count| n.checked_add(*count).ok_or_else(drift))?;
        let records = self
            .catalogs
            .checked_add(self.producers.len() as u64)
            .and_then(|n| n.checked_add(self.slots.len() as u64))
            .and_then(|n| n.checked_add(rows))
            .and_then(|n| n.checked_add(1))
            .ok_or_else(drift)?;
        let end = End {
            commit: DecimalU64::new(self.cut),
            catalog_records: DecimalU64::new(self.catalogs),
            producer_records: DecimalU64::new(self.producers.len() as u64),
            slot_records: (!self.slots.is_empty())
                .then_some(DecimalU64::new(self.slots.len() as u64)),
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
