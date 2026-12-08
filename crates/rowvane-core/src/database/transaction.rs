use super::recorded_trace::TraceBuilder;
use super::window::SourceAdvance;
use super::*;
use crate::{bag::Delta, operators::WorkBudget};
use std::io::{self, Write};

struct RequestBytes(usize);
impl Write for RequestBytes {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        let next = self
            .0
            .checked_add(b.len())
            .ok_or_else(|| io::Error::other("request size overflow"))?;
        if next > 1_048_576 {
            return Err(io::Error::other("request exceeds 1 MiB"));
        }
        self.0 = next;
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Database {
    pub fn prepare(&self, batch: &Batch) -> Result<PreparedBatch> {
        self.prepare_policy(batch, &self.limits, false)
    }
    pub(crate) fn prepare_policy(
        &self,
        batch: &Batch,
        limits: &Limits,
        recovery: bool,
    ) -> Result<PreparedBatch> {
        self.prepare_internal(batch, limits, recovery, None, None)
    }

    pub(crate) fn prepare_source_watermark(
        &self,
        table: &str,
        watermark: Option<i64>,
        retire_rows: bool,
        limits: &Limits,
        recovery: bool,
    ) -> Result<PreparedBatch> {
        self.prepare_internal(
            &Batch::default(),
            limits,
            recovery,
            None,
            watermark.map(|watermark| SourceAdvance::Watermark {
                table,
                watermark,
                retire_rows,
            }),
        )
    }
    pub(crate) fn prepare_source_clock(
        &self,
        table: &str,
        time: i64,
        limits: &Limits,
        recovery: bool,
    ) -> Result<PreparedBatch> {
        self.prepare_internal(
            &Batch::default(),
            limits,
            recovery,
            None,
            Some(SourceAdvance::Rolling { table, time }),
        )
    }

    pub fn prepare_recorded(&self, batch: &Batch) -> Result<(PreparedBatch, RecordedTrace)> {
        let mut trace = TraceBuilder::new(self.commit);
        let candidate =
            self.prepare_internal(batch, &self.limits, false, Some(&mut trace), None)?;
        Ok((candidate, trace.finish()))
    }

    fn prepare_internal(
        &self,
        batch: &Batch,
        limits: &Limits,
        recovery: bool,
        mut trace: Option<&mut TraceBuilder>,
        advance: Option<SourceAdvance<'_>>,
    ) -> Result<PreparedBatch> {
        self.check_expected_commit(batch.expected_commit)?;
        if batch.operations.len() > limits.max_batch_ops {
            return Err(Error::new("BATCH_LIMIT", "batch operation limit exceeded"));
        }
        if !recovery {
            serde_json::to_writer(&mut RequestBytes(0), &batch.operations).map_err(|e| {
                Error::new(
                    if e.is_io() {
                        "REQUEST_LIMIT"
                    } else {
                        "INVALID_VALUE"
                    },
                    e.to_string(),
                )
            })?;
        }
        let mut budget = WorkBudget::new(limits);
        budget.charge(batch.operations.len() as u64)?;
        type Images = (Option<Row>, Option<Row>);
        let mut overlay: BTreeMap<(String, Value), Images> = BTreeMap::new();
        let validate_windows = !batch.operations.is_empty() && self.has_window_views();
        for operation in &batch.operations {
            budget.charge(1)?;
            let (table_id, row, delete_key, is_insert) = match operation {
                Mutation::Insert { table_id, row } => (table_id, Some(row), None, true),
                Mutation::Upsert { table_id, row } => (table_id, Some(row), None, false),
                Mutation::Delete { table_id, key } => (table_id, None, Some(key), false),
            };
            let table = self
                .tables
                .get(table_id)
                .ok_or_else(|| Error::new("UNKNOWN_TABLE", "mutation table not found"))?;
            let key = if let Some(row) = row {
                table.schema.validate(row)?;
                budget.reserve_bytes(crate::memory::value(&row[table.schema.primary_key()]))?;
                row[table.schema.primary_key()].clone()
            } else {
                let key = delete_key
                    .ok_or_else(|| Error::new("INVALID_MUTATION", "delete key missing"))?;
                key.validate()?;
                if key.is_null() {
                    return Err(Error::new("NULL_VIOLATION", "primary key cannot be NULL"));
                }
                if key.data_type() != table.schema.columns()[table.schema.primary_key()].data_type {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "delete key type differs from primary key",
                    ));
                }
                budget.reserve_bytes(crate::memory::value(key))?;
                key.clone()
            };
            budget.reserve_bytes(
                crate::memory::value(&key).saturating_add(table_id.len() as u64 + 80),
            )?;
            let images = match overlay.entry((table_id.clone(), key.clone())) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    if let Some(before) = table.rows.get(&key) {
                        budget.reserve_bytes(crate::memory::row(before).saturating_mul(2))?;
                    }
                    let before = table.rows.get(&key).cloned();
                    entry.insert((before.clone(), before))
                }
            };
            if is_insert && images.1.is_some() {
                return Err(Error::new(
                    "DUPLICATE_KEY",
                    "INSERT key already exists in transaction state",
                ));
            }
            if validate_windows {
                self.validate_window_change(table_id, images.1.as_ref(), row, &mut budget)?;
            }
            if let Some(row) = row {
                budget.reserve_bytes(crate::memory::row(row))?;
            }
            images.1 = row.cloned();
        }
        budget.reserve_bytes((overlay.len() * std::mem::size_of::<NormalizedChange>()) as u64)?;
        let mut changes = Vec::with_capacity(overlay.len());
        let mut deltas: BTreeMap<String, Delta> = BTreeMap::new();
        for ((table_id, key), (before, after)) in overlay {
            if before == after {
                continue;
            }
            budget.reserve_bytes(
                (table_id.len() + std::mem::size_of::<NormalizedChange>() + 80) as u64,
            )?;
            let delta = deltas.entry(table_id.clone()).or_default();
            if let Some(row) = &before {
                budget.emit_clone(delta, row, -1)?;
            }
            if let Some(row) = &after {
                budget.emit_clone(delta, row, 1)?;
            }
            changes.push(NormalizedChange {
                table_id,
                key,
                before,
                after,
            });
        }
        let mut staged_base_rows_copied = 0;
        let mut staged_result_rows_copied: usize =
            self.views.values().map(|v| v.result.rows().len()).sum();
        budget.charge(staged_result_rows_copied as u64)?;
        let clock_advance = matches!(&advance, Some(SourceAdvance::Rolling { .. }));
        for view in self.views.values() {
            if let Some(aggregate) = &view.aggregate {
                budget.charge(if clock_advance || view.rolling.is_some() {
                    aggregate.copy_work()
                } else {
                    aggregate.counted_copy_work()
                })?;
            }
            if let Some(index) = &view.rolling {
                budget.charge(index.copy_work())?;
            }
            if clock_advance && let Some((left, right)) = &view.indexes {
                budget.charge(left.copy_work())?;
                budget.charge(right.copy_work())?;
            }
        }
        budget.reserve_bytes(self.estimated_clone_bytes())?;
        let mut next = self.clone();
        for change in &changes {
            if let Some(trace) = trace.as_deref_mut() {
                trace.source(change);
            }
            let table = next
                .tables
                .get_mut(&change.table_id)
                .ok_or_else(|| Error::new("INVARIANT_VIOLATION", "normalized table missing"))?;
            if table.rows.get(&change.key) != change.before.as_ref() {
                return Err(Error::new(
                    "INVARIANT_VIOLATION",
                    "normalized before-image mismatch",
                ));
            }
            if let Some(after) = &change.after {
                budget.reserve_bytes(
                    crate::memory::row(after)
                        .saturating_add(crate::memory::value(&change.key))
                        .saturating_add(80),
                )?;
                staged_base_rows_copied +=
                    table
                        .rows
                        .insert(change.key.clone(), after.clone(), &mut budget)?;
            } else {
                staged_base_rows_copied += table.rows.remove(&change.key, &mut budget)?.1;
            }
        }
        let mut total = 0_usize;
        for table in next.tables.values() {
            if table.rows.len() > limits.max_rows_per_table {
                return Err(Error::new(
                    "ROW_LIMIT",
                    "candidate table row limit exceeded",
                ));
            }
            total = total
                .checked_add(table.rows.len())
                .ok_or_else(|| Error::new("ROW_LIMIT", "total row counter overflow"))?;
        }
        if total > limits.max_total_rows {
            return Err(Error::new(
                "ROW_LIMIT",
                "candidate total row limit exceeded",
            ));
        }
        for (view_id, view) in &mut next.views {
            if view
                .plan
                .inputs
                .iter()
                .any(|input| deltas.contains_key(&input.id))
            {
                staged_result_rows_copied += view.result.rows().len();
                let clock = self.rolling_clock_for(&view.plan.inputs[0].id);
                view.maintain(view_id, &deltas, clock, &mut budget, trace.as_deref_mut())?;
            }
        }
        match advance {
            Some(SourceAdvance::Watermark {
                table,
                watermark,
                retire_rows,
            }) => {
                let moved = self.window_frontiers.get(table).copied() != Some(watermark);
                next.advance_window_frontier(table, watermark, &mut budget)?;
                if moved && retire_rows {
                    staged_base_rows_copied +=
                        next.retire_window_rows(table, watermark, &mut changes, &mut budget)?;
                }
            }
            Some(SourceAdvance::Rolling { table, time }) => {
                next.advance_rolling_clock(table, time, &mut budget)?
            }
            None => {}
        }
        next.check_memory()?;
        next.commit = self.next_commit()?;
        next.root = Arc::new(());
        let receipt = BatchReceipt {
            commit: next.commit,
            operation_count: batch.operations.len(),
            changed_key_count: changes.len(),
            work_units: budget.used(),
            staged_base_rows_copied,
            staged_result_rows_copied,
            staged_bytes_estimate: budget.staged_bytes(),
        };
        Ok(PreparedBatch {
            base_commit: self.commit,
            base_token: self.root.clone(),
            next,
            receipt,
            changes,
        })
    }
    pub fn publish(&mut self, candidate: PreparedBatch) -> Result<BatchReceipt> {
        let (next, receipt) = self.complete_batch(candidate)?;
        *self = next;
        Ok(receipt)
    }
    pub(crate) fn complete_batch(&self, candidate: PreparedBatch) -> Result<(Self, BatchReceipt)> {
        if candidate.base_commit != self.commit || !Arc::ptr_eq(&candidate.base_token, &self.root) {
            return Err(Error::new(
                "CONFLICT",
                "prepared candidate is based on another published root",
            ));
        }
        Ok((candidate.next, candidate.receipt))
    }
    pub fn apply_batch(&mut self, batch: &Batch) -> Result<BatchReceipt> {
        let candidate = self.prepare(batch)?;
        self.publish(candidate)
    }
}
