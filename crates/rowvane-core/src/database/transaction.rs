use super::recorded_trace::TraceBuilder;
use super::window::SourceAdvance;
use super::*;
use crate::{bag::Delta, operators::WorkBudget};
use std::io::{self, Write};

struct RequestBytes(usize);

enum PrepareObservation<'a> {
    Trace(&'a mut TraceBuilder),
    Report(ReportImpactCheck<'a>),
}

impl Write for RequestBytes {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        let next = self
            .0
            .checked_add(b.len())
            .ok_or_else(|| io::Error::other("request size overflow"))?;
        if next > MAX_MUTATION_BATCH_BYTES {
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
        self.prepare_internal(batch, limits, recovery, None, None, None)
    }

    pub(crate) fn prepare_report_impact(
        &self,
        batch: &Batch,
        limits: &Limits,
        report: ReportImpactCheck<'_>,
    ) -> Result<PreparedBatch> {
        self.prepare_internal(
            batch,
            limits,
            false,
            Some(PrepareObservation::Report(report)),
            None,
            None,
        )
    }

    pub(crate) fn prepare_cold_policy(
        &self,
        batch: &Batch,
        limits: &Limits,
        recovery: bool,
        before: &BeforeImages,
    ) -> Result<PreparedBatch> {
        self.prepare_internal(batch, limits, recovery, None, None, Some(before))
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
            None,
        )
    }
    pub(crate) fn prepare_source_clock(
        &self,
        table: &str,
        time: i64,
        limits: &Limits,
        recovery: bool,
        report: Option<ReportImpactCheck<'_>>,
    ) -> Result<PreparedBatch> {
        self.prepare_internal(
            &Batch::default(),
            limits,
            recovery,
            report.map(PrepareObservation::Report),
            Some(SourceAdvance::Rolling { table, time }),
            None,
        )
    }

    pub fn prepare_recorded(&self, batch: &Batch) -> Result<(PreparedBatch, RecordedTrace)> {
        let mut trace = TraceBuilder::new(self.commit);
        let candidate = self.prepare_internal(
            batch,
            &self.limits,
            false,
            Some(PrepareObservation::Trace(&mut trace)),
            None,
            None,
        )?;
        Ok((candidate, trace.finish()))
    }

    fn prepare_internal(
        &self,
        batch: &Batch,
        limits: &Limits,
        recovery: bool,
        observation: Option<PrepareObservation<'_>>,
        advance: Option<SourceAdvance<'_>>,
        disk_before: Option<&BeforeImages>,
    ) -> Result<PreparedBatch> {
        self.check_expected_commit(batch.expected_commit)?;
        let (mut trace, mut report) = match observation {
            Some(PrepareObservation::Trace(trace)) => (Some(trace), None),
            Some(PrepareObservation::Report(report)) => (None, Some(report)),
            None => (None, None),
        };
        if let Some(check) = &report
            && self.snapshot_ref(check.target.view_id)?.generation != check.target.generation
        {
            return Err(Error::new(
                "VIEW_GENERATION_STALE",
                "the selected report generation changed",
            ));
        }
        if advance.is_some() && self.cold_rows.is_some() {
            return Err(Error::new(
                "COLD_SOURCE_CONTROL",
                "source controls need cold storage maintenance",
            ));
        }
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
                    let loaded = if self.cold_row_count(table_id).is_some() {
                        let value = disk_before
                            .and_then(|rows| rows.get(table_id))
                            .and_then(|rows| rows.get(&key))
                            .ok_or_else(|| {
                                Error::new(
                                    "COLD_BEFORE_IMAGE_REQUIRED",
                                    "storage must supply the old row for this key",
                                )
                            })?;
                        if let Some(row) = value {
                            table.schema.validate(row)?;
                            if row[table.schema.primary_key()] != key {
                                return Err(Error::new(
                                    "COLD_BEFORE_IMAGE_MISMATCH",
                                    "old row has another primary key",
                                ));
                            }
                        }
                        value.as_ref()
                    } else {
                        table.rows.get(&key)
                    };
                    if let Some(before) = loaded {
                        budget.reserve_bytes(crate::memory::row(before).saturating_mul(2))?;
                    }
                    let before = loaded.cloned();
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
        budget.reserve_bytes(self.estimated_clone_bytes())?;
        if !changes.is_empty() {
            budget.reserve_bytes(self.cold_counts_bytes())?;
        }
        let mut next = self.clone();
        for change in &changes {
            if let Some(trace) = trace.as_deref_mut() {
                trace.source(change);
            }
            if let Some(counts) = &mut next.cold_rows
                && let Some(count) = Arc::make_mut(counts).get_mut(&change.table_id)
            {
                *count = count
                    .checked_sub(usize::from(change.before.is_some()))
                    .and_then(|count| count.checked_add(usize::from(change.after.is_some())))
                    .ok_or_else(|| Error::new("ROW_LIMIT", "cold table row count overflow"))?;
                continue;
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
        for (id, table) in &next.tables {
            let count = next.cold_row_count(id).unwrap_or(table.rows.len());
            if count > limits.max_rows_per_table {
                return Err(Error::new(
                    "ROW_LIMIT",
                    "candidate table row limit exceeded",
                ));
            }
            total = total
                .checked_add(count)
                .ok_or_else(|| Error::new("ROW_LIMIT", "total row counter overflow"))?;
        }
        if total > limits.max_total_rows {
            return Err(Error::new(
                "ROW_LIMIT",
                "candidate total row limit exceeded",
            ));
        }
        for (view_id, view) in &self.views {
            if view
                .plan
                .inputs
                .iter()
                .any(|input| deltas.contains_key(&input.id))
            {
                let clock = self.rolling_clock_for(&view.plan.inputs[0].id);
                // Only earlier consumers hold indexes for the new base cut.
                let mut reusable = next.reusable_arrangements(&view.plan, Some(view_id));
                let candidate = next.views.get_mut(view_id).expect("cloned candidate view");
                let output = candidate.maintain(
                    view_id,
                    &deltas,
                    clock,
                    &mut budget,
                    trace.as_deref_mut(),
                    |side, old, delta, budget| {
                        reusable[side]
                            .take()
                            .map_or_else(|| old.apply(delta, budget), Ok)
                    },
                )?;
                if let Some(check) = &mut report
                    && check.target.view_id == view_id
                {
                    *check.summary = ReportImpact::from_delta(&output, &mut budget)?;
                    if let Some(rows) = &mut check.rows {
                        **rows = super::ReportImpactRows::from_delta(&output, &mut budget)?;
                    }
                }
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
                next.advance_rolling_clock(table, time, &mut budget, report)?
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
            staged_result_rows_copied: budget.result_rows_copied,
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
