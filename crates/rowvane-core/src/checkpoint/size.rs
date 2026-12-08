//! Derived, nonauthoritative exact encoded-length accounting. Hashes are made
//! only for actual checkpoints; admission visits changed records, not results.
use super::*;
use crate::{
    Error, Result, canonical,
    durable::{
        CatalogDefinition, Change, CheckpointSource, DurableState, PreparedTransition,
        SourceBatchPayload, SourceOutcome, SourceSnapshotRef, Transition, ViewLifecycleRequest,
    },
};
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone, Debug)]
pub(crate) struct CheckpointSize {
    cut: u64,
    cold: bool,
    payload_bytes: u64,
    catalogs: u64,
    replacements: BTreeMap<Id, u64>,
    producers: BTreeMap<Id, u64>,
    slots: BTreeMap<u8, u64>,
    sources: BTreeMap<Id, (u64, u64)>,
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
            ((self.producers.len()
                + self.tables.len()
                + self.replacements.len()
                + self.slots.len()
                + self.sources.len()) as u64)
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
                + source.checkpoint_sources().len()
                + source.replacement_count(),
            budget,
        )?;
        let mut result = Self {
            cut: source.commit(),
            cold: source.database().uses_cold_rows(),
            payload_bytes: 0,
            catalogs: 0,
            replacements: BTreeMap::new(),
            producers: BTreeMap::new(),
            slots: BTreeMap::new(),
            sources: BTreeMap::new(),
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
        for entry in source.checkpoint_sources() {
            result.replace_source(entry, budget)?;
        }
        for (table, rows) in source.checkpoint_tables() {
            let id = Id::new(table)?;
            for (key, row) in rows.iter() {
                result.add(length(
                    &RowRef {
                        table_id: &id,
                        key,
                        values: row,
                    },
                    budget,
                )?)?;
            }
            let count = source
                .database()
                .cold_row_count(table)
                .unwrap_or(rows.len());
            result.tables.insert(id, count as u64);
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
    pub fn candidate(
        &self,
        previous: &DurableState,
        candidate: &PreparedTransition,
        budget: u64,
    ) -> Result<Self> {
        // This copy contains only per-table counts and retained record lengths.
        let adds_replacement = matches!(candidate.transition(), Transition::ViewLifecycle(payload)
            if matches!(payload.request, ViewLifecycleRequest::Replace(_)) && !self.replacements.contains_key(&payload.receipt.view_id));
        Self::preflight(
            self.producers.len()
                + self.tables.len()
                + self.replacements.len()
                + self.slots.len()
                + self.sources.len()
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
            Transition::SchemaMigration(payload) => {
                next.add_catalog(candidate.transition(), budget)?;
                let id = &payload.request.table_id;
                let old = previous.database().table_rows(id.as_str())?;
                let new = candidate
                    .checkpoint_source()
                    .database()
                    .table_rows(id.as_str())?;
                if old.len() != new.len() {
                    return Err(drift());
                }
                for (key, row) in old.iter() {
                    next.apply_row_images(
                        id,
                        key,
                        Some(row),
                        Some(new.get(key).ok_or_else(drift)?),
                        budget,
                    )?;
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
                next.apply_changes(&payload.changes, budget)?;
                next.replace_producer(candidate.checkpoint_source(), &payload.producer_id, budget)?;
            }
            Transition::SourceRegistration(payload) => {
                next.replace_source_from(
                    candidate.checkpoint_source(),
                    &payload.source_id,
                    budget,
                )?;
            }
            Transition::SourceBatch(payload) => {
                next.apply_changes(&payload.changes, budget)?;
                next.apply_source_batch(previous, candidate.checkpoint_source(), payload, budget)?;
            }
            Transition::SourceControl(payload) => {
                let id = &payload.request.source_id;
                let old_source = find_source(previous.checkpoint_source(), id)?;
                let new_source = find_source(candidate.checkpoint_source(), id)?;
                let prior = old_source.control(payload.request.partition);
                let (mut records, mut bytes) = *next.sources.get(id).ok_or_else(drift)?;
                if let Some(prior) = prior {
                    let old = length(prior, budget)?;
                    next.subtract(old)?;
                    bytes = bytes.checked_sub(old).ok_or_else(drift)?;
                } else {
                    records = records.checked_add(1).ok_or_else(drift)?;
                }
                let new = length(payload.as_ref(), budget)?;
                next.add(new)?;
                bytes = bytes.checked_add(new).ok_or_else(drift)?;
                let table = &old_source.registration.definition.table_id;
                for change in candidate.changes() {
                    next.apply_row_images(
                        table,
                        &change.key,
                        change.before.as_ref(),
                        change.after.as_ref(),
                        budget,
                    )?;
                    let old = length(&old_source.revision(&change.key).ok_or_else(drift)?, budget)?;
                    let new = length(&new_source.revision(&change.key).ok_or_else(drift)?, budget)?;
                    next.subtract(old)?;
                    next.add(new)?;
                    bytes = bytes
                        .checked_sub(old)
                        .and_then(|size| size.checked_add(new))
                        .ok_or_else(drift)?;
                }
                next.sources.insert(id.clone(), (records, bytes));
            }
            Transition::RollingClock(payload) => {
                let id = &payload.request.source_id;
                let source = find_source(previous.checkpoint_source(), id)?;
                let (mut records, mut bytes) = *next.sources.get(id).ok_or_else(drift)?;
                if let Some(prior) = source.rolling_clock {
                    let old = length(prior, budget)?;
                    next.subtract(old)?;
                    bytes = bytes.checked_sub(old).ok_or_else(drift)?;
                } else {
                    records = records.checked_add(1).ok_or_else(drift)?;
                }
                let new = length(payload.as_ref(), budget)?;
                next.add(new)?;
                bytes = bytes.checked_add(new).ok_or_else(drift)?;
                next.sources.insert(id.clone(), (records, bytes));
            }
            Transition::ViewLifecycle(_) => next.add_catalog(candidate.transition(), budget)?,
        }
        next.bytes(budget)?;
        Ok(next)
    }

    fn apply_changes(&mut self, changes: &[Change], budget: u64) -> Result<()> {
        for change in changes {
            self.apply_row_images(
                &change.table_id,
                &change.key,
                change.before.as_ref(),
                change.after.as_ref(),
                budget,
            )?;
        }
        Ok(())
    }

    fn apply_row_images(
        &mut self,
        table_id: &Id,
        key: &crate::Value,
        before: Option<&Row>,
        after: Option<&Row>,
        budget: u64,
    ) -> Result<()> {
        if !self.cold
            && let Some(values) = before
        {
            self.subtract(length(
                &RowRef {
                    table_id,
                    key,
                    values,
                },
                budget,
            )?)?;
        }
        if !self.cold
            && let Some(values) = after
        {
            self.add(length(
                &RowRef {
                    table_id,
                    key,
                    values,
                },
                budget,
            )?)?;
        }
        let count = self.tables.get_mut(table_id).ok_or_else(drift)?;
        *count = count
            .checked_sub(u64::from(before.is_some()))
            .and_then(|n| n.checked_add(u64::from(after.is_some())))
            .ok_or_else(drift)?;
        Ok(())
    }

    fn replace_source_from(
        &mut self,
        source: CheckpointSource<'_>,
        id: &Id,
        budget: u64,
    ) -> Result<()> {
        let entry = source
            .checkpoint_sources()
            .find(|entry| &entry.registration.source_id == id)
            .ok_or_else(drift)?;
        self.replace_source(entry, budget)
    }

    fn apply_source_batch(
        &mut self,
        previous: &DurableState,
        source: CheckpointSource<'_>,
        payload: &SourceBatchPayload,
        budget: u64,
    ) -> Result<()> {
        let id = &payload.request.source_id;
        let old = find_source(previous.checkpoint_source(), id)?;
        let new = find_source(source, id)?;
        let (mut records, mut bytes) = *self.sources.get(id).ok_or_else(drift)?;
        let mut replace = |old: Option<u64>, new: u64| -> Result<()> {
            if let Some(prior) = old {
                self.subtract(prior)?;
                bytes = bytes.checked_sub(prior).ok_or_else(drift)?;
            } else {
                records = records.checked_add(1).ok_or_else(drift)?;
            }
            self.add(new)?;
            bytes = bytes.checked_add(new).ok_or_else(drift)?;
            Ok(())
        };
        let old_position = old.position(payload.request.partition);
        replace(
            old_position
                .map(|prior| length(prior, budget))
                .transpose()?,
            length(payload, budget)?,
        )?;
        let budget = budget
            .checked_sub(payload.request.events.len() as u64 * 96)
            .ok_or_else(super::encode::memory)?;
        let schema = &previous
            .database()
            .catalog()
            .tables
            .values()
            .find(|table| table.id == new.registration.definition.table_id.as_str())
            .ok_or_else(drift)?
            .schema;
        let mut changed = BTreeSet::new();
        for (event, outcome) in payload.request.events.iter().zip(&payload.receipt.outcomes) {
            if event.revision.is_some() && *outcome == SourceOutcome::Applied {
                changed.insert(event.change.key(schema)?);
            }
        }
        for key in changed {
            replace(
                old.revision(key)
                    .map(|prior| length(&prior, budget))
                    .transpose()?,
                length(&new.revision(key).ok_or_else(drift)?, budget)?,
            )?;
        }
        self.sources.insert(id.clone(), (records, bytes));
        Ok(())
    }

    fn replace_source(&mut self, source: SourceSnapshotRef<'_>, budget: u64) -> Result<()> {
        let mut records = 1u64;
        let mut bytes = length(source.registration, budget)?;
        for position in source.positions() {
            records = records.checked_add(1).ok_or_else(drift)?;
            bytes = bytes
                .checked_add(length(position, budget)?)
                .ok_or_else(drift)?;
        }
        for control in source.controls() {
            records = records.checked_add(1).ok_or_else(drift)?;
            bytes = bytes
                .checked_add(length(control, budget)?)
                .ok_or_else(drift)?;
        }
        if let Some(clock) = source.rolling_clock {
            records = records.checked_add(1).ok_or_else(drift)?;
            bytes = bytes
                .checked_add(length(clock, budget)?)
                .ok_or_else(drift)?;
        }
        for revision in source.revisions() {
            records = records.checked_add(1).ok_or_else(drift)?;
            bytes = bytes
                .checked_add(length(&revision, budget)?)
                .ok_or_else(drift)?;
        }
        if let Some((_, old)) = self
            .sources
            .insert(source.registration.source_id.clone(), (records, bytes))
        {
            self.subtract(old)?;
        }
        self.add(bytes)
    }

    pub fn bytes(&self, budget: u64) -> Result<u64> {
        self.bytes_with_root(budget, None)
    }

    pub fn bytes_with_root(
        &self,
        budget: u64,
        root: Option<&crate::storage::SegmentRoot>,
    ) -> Result<u64> {
        Self::preflight(
            self.producers.len()
                + self.tables.len()
                + self.replacements.len()
                + self.slots.len()
                + self.sources.len(),
            budget,
        )?;
        let rows = if self.cold {
            0
        } else {
            self.tables
                .values()
                .try_fold(0u64, |n, count| n.checked_add(*count).ok_or_else(drift))?
        };
        let source_records = self.sources.values().try_fold(0u64, |n, (count, _)| {
            n.checked_add(*count).ok_or_else(drift)
        })?;
        let records = self
            .catalogs
            .checked_add(self.producers.len() as u64)
            .and_then(|n| n.checked_add(self.slots.len() as u64))
            .and_then(|n| n.checked_add(rows))
            .and_then(|n| n.checked_add(source_records))
            .and_then(|n| n.checked_add(1))
            .ok_or_else(drift)?;
        let end = End {
            segment_root: root.map(|root| root.checkpoint_value(budget)).transpose()?,
            commit: DecimalU64::new(self.cut),
            catalog_records: DecimalU64::new(self.catalogs),
            producer_records: DecimalU64::new(self.producers.len() as u64),
            slot_records: (!self.slots.is_empty())
                .then_some(DecimalU64::new(self.slots.len() as u64)),
            source_records: (source_records > 0).then_some(DecimalU64::new(source_records)),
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

fn find_source<'a>(source: CheckpointSource<'a>, id: &Id) -> Result<SourceSnapshotRef<'a>> {
    source
        .checkpoint_sources()
        .find(|entry| &entry.registration.source_id == id)
        .ok_or_else(drift)
}
