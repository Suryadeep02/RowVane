use super::{digest::*, format::*, *};
use crate::{
    Error, Result,
    durable::{CheckpointSource, DurableState},
    storage::SegmentRoot,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io::{self, Write};
pub(super) fn memory() -> Error {
    Error::new(
        "MEMORY_LIMIT",
        "checkpoint encoding exceeds configured staging estimate",
    )
}
struct Records<'a, W: Write> {
    out: Output<'a, W>,
    logical: Sha256,
    records: u64,
    budget: u64,
}
impl<W: Write> Records<'_, W> {
    fn append<T: Serialize + ?Sized>(&mut self, kind: u16, value: &T) -> Result<()> {
        let payload = canonical_payload(value, self.budget)?;
        let next = self
            .records
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "checkpoint ordinal exhausted"))?;
        let header = record_header(kind, next, payload.len())?;
        self.out
            .write_all(&header)
            .and_then(|_| self.out.write_all(&payload))
            .and_then(|_| self.out.write_all(&footer(&payload)))
            .map_err(|_| io_error())?;
        if kind != 4 {
            logical_record(&mut self.logical, kind, &payload);
        }
        self.records = next;
        Ok(())
    }
}
pub fn write_checkpoint<W: Write>(
    writer: &mut W,
    instance: &Id,
    state: &DurableState,
    budget: CheckpointBudget,
) -> Result<CheckpointSummary> {
    write_checkpoint_with_root(writer, instance, state, None, budget)
}

pub(crate) fn write_checkpoint_with_root<W: Write>(
    writer: &mut W,
    instance: &Id,
    state: &DurableState,
    segment_root: Option<&SegmentRoot>,
    budget: CheckpointBudget,
) -> Result<CheckpointSummary> {
    write_source(
        writer,
        instance,
        state.checkpoint_source(),
        segment_root,
        budget,
    )
}
fn write_source<W: Write>(
    writer: &mut W,
    instance: &Id,
    state: CheckpointSource<'_>,
    segment_root: Option<&SegmentRoot>,
    budget: CheckpointBudget,
) -> Result<CheckpointSummary> {
    let slots = state.checkpoint_slots();
    let slot_count = slots.len() as u64;
    let cold = state.database().uses_cold_rows();
    let version = if let Some(root) = segment_root {
        if !cold || !root.matches_frame(identity(instance), state.commit()) {
            return Err(corrupt());
        }
        Version::V8
    } else if cold {
        return Err(corrupt());
    } else if state.has_versioned_schemas() {
        Version::V7
    } else if state.has_rolling_clocks() {
        Version::V6
    } else if state.has_source_controls() {
        Version::V5
    } else if state.checkpoint_sources().len() > 0 {
        Version::V4
    } else if slot_count > 0 {
        Version::V3
    } else if state.has_lifecycle() {
        Version::V2
    } else {
        Version::V1
    };
    let tables = state.checkpoint_tables().count();
    let control = 4096u64.saturating_add((tables as u64).saturating_mul(256));
    if control > budget.max_staged_bytes {
        return Err(memory());
    }
    let catalog = state
        .checkpoint_catalog(budget.max_staged_bytes - control)
        .map_err(|error| {
            if error.code == "RECOVERY_RESOURCE_INCOMPATIBLE" {
                memory()
            } else {
                error
            }
        })?;
    let retained = control.saturating_add(
        (catalog.capacity() * std::mem::size_of::<&crate::durable::Transition>()) as u64,
    );
    let available = budget
        .max_staged_bytes
        .checked_sub(retained)
        .ok_or_else(memory)?;
    let derived_sha256 = derived(instance, state, version, available)?;
    let mut records = Records {
        out: Output {
            inner: writer,
            hash: Sha256::new(),
            bytes: 0,
        },
        logical: seed(version.logical_domain(), instance, state.commit()),
        records: 0,
        budget: available,
    };
    records
        .out
        .write_all(&header(instance, state.commit(), version))
        .map_err(|_| io_error())?;
    let catalog_records = catalog.len() as u64;
    for record in catalog {
        records.append(1, record)?;
    }
    let mut producer_records = 0u64;
    for producer in state.checkpoint_producers() {
        records.append(2, &producer)?;
        producer_records = producer_records
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "producer count exhausted"))?;
    }
    for slot in slots {
        records.append(5, slot)?;
    }
    let before_sources = records.records;
    for source in state.checkpoint_sources() {
        records.append(6, source.registration)?;
        for position in source.positions() {
            records.append(7, position)?;
        }
        for control in source.controls() {
            records.append(9, control)?;
        }
        if let Some(clock) = source.rolling_clock {
            records.append(10, clock)?;
        }
        for revision in source.revisions() {
            records.append(8, &revision)?;
        }
    }
    let source_records = records.records - before_sources;
    let mut rows = 0u64;
    let mut table_rows = Vec::with_capacity(tables);
    for (table, values) in state.checkpoint_tables() {
        let table_id = Id::new(table)?;
        for (key, row) in values.iter() {
            records.append(
                3,
                &RowRef {
                    table_id: &table_id,
                    key,
                    values: row,
                },
            )?;
            rows = rows
                .checked_add(1)
                .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "checkpoint row count exhausted"))?;
        }
        table_rows.push(TableRows {
            table_id,
            rows: DecimalU64::new(
                state
                    .database()
                    .cold_row_count(table)
                    .unwrap_or(values.len()) as u64,
            ),
        });
    }
    let root_value = segment_root
        .map(|root| root.checkpoint_value(available))
        .transpose()?;
    if cold {
        logical_record(
            &mut records.logical,
            4,
            &canonical_payload(&(&table_rows, &root_value), available)?,
        );
    }
    let logical_sha256 = format!("{:x}", records.logical.clone().finalize());
    let total = records
        .records
        .checked_add(1)
        .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "checkpoint ordinal exhausted"))?;
    records.append(
        4,
        &End {
            commit: DecimalU64::new(state.commit()),
            catalog_records: DecimalU64::new(catalog_records),
            producer_records: DecimalU64::new(producer_records),
            slot_records: (slot_count > 0).then_some(DecimalU64::new(slot_count)),
            source_records: (source_records > 0).then_some(DecimalU64::new(source_records)),
            row_records: DecimalU64::new(rows),
            records: DecimalU64::new(total),
            table_rows,
            logical_sha256: logical_sha256.clone(),
            derived_sha256: derived_sha256.clone(),
            segment_root: root_value,
        },
    )?;
    Ok(CheckpointSummary {
        cut: state.commit(),
        bytes: records.out.bytes,
        records: records.records,
        rows,
        logical_sha256,
        derived_sha256,
        file_sha256: format!("{:x}", records.out.hash.finalize()),
    })
}
pub fn measure_checkpoint(
    instance: &Id,
    state: &DurableState,
    budget: CheckpointBudget,
) -> Result<CheckpointSummary> {
    write_checkpoint(&mut io::sink(), instance, state, budget)
}
