//! A private database under reconstruction; errors discard the whole builder.
use super::*;
use crate::{
    durable::{CatalogDefinition, DecimalU64, Id, Transition, ViewLifecycleRequest},
    operators::{RebuildBudget, WorkBudget, joined_row, null_row, project_row},
    sql::JoinKind,
};
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReconstructionWork {
    pub base_rows: u64,
    pub arrangement_rows: u64,
    pub joined_pairs: u64,
    pub view_input_rows: u64,
    pub result_rows: u64,
}
fn count(counter: &mut u64) -> Result<()> {
    *counter = counter
        .checked_add(1)
        .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "reconstruction work counter overflow"))?;
    Ok(())
}
pub(crate) struct RestoreDatabase {
    database: Database,
    last_catalog_commit: u64,
    bytes: u64,
    work: ReconstructionWork,
}
pub(crate) type VisitBaseRows<'a> =
    dyn FnMut(&str, &Schema, u64, &mut dyn FnMut(&Row) -> Result<()>) -> Result<()> + 'a;
pub(crate) type BuildRows<'a> = (u64, &'a mut VisitBaseRows<'a>);

impl RestoreDatabase {
    pub(crate) fn new(limits: Limits) -> Result<Self> {
        let database = Database::new(limits);
        database.check_memory()?;
        let bytes = database.estimated_bytes();
        Ok(Self {
            bytes,
            work: ReconstructionWork::default(),
            database,
            last_catalog_commit: 0,
        })
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.bytes
    }
    pub(crate) fn view_plan(&self, id: &str) -> Result<&Plan> {
        self.database.view_plan(id)
    }
    pub(crate) fn table_rows(&self, id: &str) -> Result<&TableRows> {
        self.database.table_rows(id)
    }
    pub(crate) fn table_schema(&self, id: &str) -> Result<&Schema> {
        self.database.table_schema(id)
    }
    pub(crate) fn table_schema_version(&self, id: &str) -> Result<u64> {
        self.database.table_schema_version(id)
    }

    pub(crate) fn set_cold_counts(&mut self, counts: BTreeMap<String, usize>) -> Result<()> {
        if counts.keys().ne(self.database.tables.keys()) {
            return Err(Error::new(
                "CORRUPT_CHECKPOINT",
                "cold table inventory differs from catalog",
            ));
        }
        self.database.cold_rows = Some(Arc::new(counts));
        self.bytes = self
            .bytes
            .saturating_add(Database::DISK_STATE_FIELDS_BYTES as u64)
            .saturating_add(self.database.cold_counts_bytes());
        Ok(())
    }

    pub(crate) fn source_watermark(
        &mut self,
        table: &str,
        watermark: i64,
        limits: &Limits,
    ) -> Result<()> {
        let bytes = self
            .bytes
            .saturating_add(super::window::frontier_bytes(table));
        if bytes > limits.max_state_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "watermark state exceeds the rebuild estimate",
            ));
        }
        if self
            .database
            .window_frontiers
            .insert(table.into(), watermark)
            .is_some()
        {
            return Err(Error::new(
                "CORRUPT_CHECKPOINT",
                "duplicate source watermark",
            ));
        }
        self.bytes = bytes;
        Ok(())
    }

    pub(crate) fn rolling_clock(&mut self, table: &str, time: i64, limits: &Limits) -> Result<()> {
        let mut state = RebuildBudget::new(self.bytes, limits)?;
        state.reserve(super::window::frontier_bytes(table))?;
        self.database
            .advance_rolling_clock(table, time, &mut state.work(), None)?;
        self.bytes = state.bytes;
        Ok(())
    }
    pub(crate) fn catalog(&mut self, record: &Transition, limits: &Limits) -> Result<()> {
        let commit = record.commit();
        if commit == 0 || commit <= self.last_catalog_commit {
            return Err(Error::new(
                "CORRUPT_CHECKPOINT",
                "catalog creation commits are not strictly ordered",
            ));
        }
        // Only a private recovering database has sparse creation positions.
        // No fake data/producer submissions are used to fill the gaps.
        self.database.commit = commit - 1;
        let (id, candidate) = match record {
            Transition::Catalog(payload) => {
                let id = payload.catalog_id.as_str();
                let candidate = match &payload.definition {
                    CatalogDefinition::Table(table) => self.database.prepare_table(
                        id,
                        table.name.clone(),
                        table.schema()?,
                        limits,
                    )?,
                    CatalogDefinition::View(view) => {
                        self.database
                            .prepare_view(id, view.name.clone(), &view.sql, limits)?
                    }
                };
                (id, candidate)
            }
            Transition::ViewLifecycle(payload) => {
                let id = payload.receipt.view_id.as_str();
                let candidate = match &payload.request {
                    ViewLifecycleRequest::Build(body) => self.database.prepare_loaded_view(
                        id,
                        body.name.clone(),
                        &body.sql,
                        body.expected_commit.map(DecimalU64::get),
                        limits,
                        None,
                    )?,
                    ViewLifecycleRequest::Replace(body) => {
                        // The first generation is known to have remained active until a direct
                        // replacement. A later replacement can have pruned intermediate plans.
                        if body.expected_generation.get() == 1
                            && let Some(view) = self.database.views.get(id)
                            && view.needs_schema_rebind(&self.database.catalog)
                        {
                            view.rebind_schema(
                                &self.database.catalog,
                                &mut WorkBudget::new(limits),
                            )?;
                        }
                        let view = self.database.views.get_mut(id).ok_or_else(|| {
                            Error::new("CORRUPT_CHECKPOINT", "replacement has no creation record")
                        })?;
                        if view.generation != 1 || view.name != payload.definition.name {
                            return Err(Error::new(
                                "CORRUPT_CHECKPOINT",
                                "replacement differs from retained view identity",
                            ));
                        }
                        // Sparse history validation checks that any omitted
                        // intermediate generations can fit in their commit slots.
                        view.generation = body.expected_generation.get();
                        self.database.prepare_view_replacement(
                            id,
                            body.expected_generation.get(),
                            &body.sql,
                            body.expected_commit.map(DecimalU64::get),
                            limits,
                            None,
                        )?
                    }
                };
                (id, candidate)
            }
            Transition::SchemaMigration(payload) => {
                let id = payload.request.table_id.as_str();
                let candidate = self.database.prepare_add_column_mode(
                    id,
                    payload.request.expected_schema_version.get(),
                    payload.request.column(),
                    payload.request.default.clone(),
                    limits,
                    false,
                )?;
                (id, candidate)
            }
            _ => {
                return Err(Error::new(
                    "CORRUPT_CHECKPOINT",
                    "record is not a catalog operation",
                ));
            }
        };
        self.database.publish_catalog(candidate)?;
        if let Some(view) = record.view_definition() {
            let plan = self.database.view_plan(id)?;
            if plan.semantic_version() != view.plan_semantic_version
                || !plan
                    .inputs
                    .iter()
                    .map(|input| input.id.as_str())
                    .eq(view.bound_table_ids.iter().map(Id::as_str))
                || plan.output_schema.len() != view.output_schema.len()
                || !plan
                    .output_schema
                    .iter()
                    .zip(&view.output_schema)
                    .all(|(actual, stored)| {
                        actual.name == stored.name
                            && actual.data_type == stored.data_type
                            && actual.nullable == stored.nullable
                    })
            {
                return Err(Error::new(
                    "CORRUPT_CHECKPOINT",
                    "rebound view differs from stored semantics",
                ));
            }
        }
        self.bytes = self.database.estimated_bytes();
        self.last_catalog_commit = commit;
        Ok(())
    }
    pub(crate) fn rebind_migrated_views(&mut self, limits: &Limits) -> Result<()> {
        let mut budget = WorkBudget::new(limits);
        budget.reserve_bytes(self.bytes)?;
        for view in self.database.views.values_mut() {
            if view.needs_schema_rebind(&self.database.catalog) {
                view.plan = view.rebind_schema(&self.database.catalog, &mut budget)?;
                view.initialize_state(&mut budget)?;
            }
        }
        self.bytes = self.database.estimated_bytes();
        if self.bytes > limits.max_state_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "rebound views exceed the configured state estimate",
            ));
        }
        Ok(())
    }
    pub(crate) fn row(&mut self, table_id: &Id, row: Row, limits: &Limits) -> Result<()> {
        let table = self
            .database
            .tables
            .get(table_id.as_str())
            .ok_or_else(|| Error::new("CORRUPT_CHECKPOINT", "row names an unknown table"))?;
        table.schema.validate(&row)?;
        let primary = &row[table.schema.primary_key()];
        if table.rows.contains_key(primary) {
            return Err(Error::new(
                "CORRUPT_CHECKPOINT",
                "duplicate checkpoint primary key",
            ));
        }
        let before = table.rows.estimated_bytes();
        let extra = table.rows.additional_insert_bytes(primary, &row);
        let mut state = RebuildBudget::new(self.bytes, limits)?;
        state.reserve(extra)?;
        let mut work = state.work();
        work.reserve_bytes(crate::memory::value(primary).saturating_add(64))?;
        let key = primary.clone();
        let rows = &mut self
            .database
            .tables
            .get_mut(table_id.as_str())
            .expect("validated table")
            .rows;
        rows.build_insert(key, row, &mut work)?;
        self.bytes = (self.bytes - before).saturating_add(rows.estimated_bytes());
        count(&mut self.work.base_rows)?;
        Ok(())
    }
    pub(crate) fn finish(
        mut self,
        cut: u64,
        limits: &Limits,
        mut cold_rows: Option<&mut VisitBaseRows<'_>>,
    ) -> Result<(Database, ReconstructionWork)> {
        let mut state = RebuildBudget::new(self.bytes, limits)?;
        let tables = &self.database.tables;
        let mut visit = |id: &str, emit: &mut dyn FnMut(&Row) -> Result<()>| {
            let table = &tables[id];
            match &mut cold_rows {
                Some(stream) => stream(id, &table.schema, table.schema_version, emit),
                None => table.rows.values().try_for_each(emit),
            }
        };
        if let Some(counts) = &self.database.cold_rows {
            for (id, count_expected) in counts.iter() {
                let mut observed = 0u64;
                visit(id, &mut |_| count(&mut observed))?;
                if observed != *count_expected as u64 {
                    return Err(Error::new(
                        "CORRUPT_CHECKPOINT",
                        "cold table row count differs",
                    ));
                }
                self.work.base_rows =
                    self.work.base_rows.checked_add(observed).ok_or_else(|| {
                        Error::new("COUNTER_OVERFLOW", "reconstruction base row count overflow")
                    })?;
            }
        }
        let mut pending = std::mem::take(&mut self.database.views);
        while let Some((id, mut view)) = pending.pop_first() {
            // Initial global-aggregate output is replaced once, never per row.
            view.result = Relation::default();
            let shared = self.database.reusable_arrangements(&view.plan, None);
            if let Some((left, right)) = &mut view.indexes {
                for (side, (index, existing)) in [left, right].into_iter().zip(shared).enumerate() {
                    if let Some(existing) = existing {
                        // Retain the per-consumer state estimate used for admission.
                        state.reserve(
                            existing
                                .estimated_bytes()
                                .saturating_sub(index.estimated_bytes()),
                        )?;
                        *index = existing;
                    } else {
                        let key = super::arrangements::ArrangementKey::for_input(
                            &view.plan,
                            side,
                            &self.database.tables,
                        )
                        .ok_or_else(|| {
                            Error::new("INVALID_PLAN", "rebuild arrangement key is missing")
                        })?;
                        visit(&view.plan.inputs[side].id, &mut |row| {
                            index.restore_row(row, &mut state)?;
                            if !row[key.column()].is_null() {
                                count(&mut self.work.arrangement_rows)?;
                            }
                            Ok(())
                        })?;
                    }
                }
            }
            let plan = &view.plan;
            let aggregate = &mut view.aggregate;
            let result = &mut view.result;
            if let Some(join) = &plan.join {
                let right = &view.indexes.as_ref().expect("bound join indexes").1;
                visit(&plan.inputs[0].id, &mut |l| {
                    let key = &l[join.left];
                    if let Some(bucket) = right.bucket(key) {
                        for (r, weight) in bucket.rows() {
                            // Base keys make each indexed input row unique.
                            if *weight != 1 {
                                return Err(Error::new(
                                    "INVARIANT_VIOLATION",
                                    "non-keyed rebuild input",
                                ));
                            }
                            count(&mut self.work.joined_pairs)?;
                            count(&mut self.work.view_input_rows)?;
                            let mut work = state.work();
                            let row = joined_row(l, r, &mut work)?;
                            restore_output(plan, aggregate, result, &row, &mut state, work)?;
                        }
                    } else if join.kind == JoinKind::Left {
                        count(&mut self.work.view_input_rows)?;
                        let mut work = state.work();
                        let right = null_row(plan.inputs[1].schema.columns(), &mut work)?;
                        let row = joined_row(l, &right, &mut work)?;
                        restore_output(plan, aggregate, result, &row, &mut state, work)?;
                    }
                    Ok(())
                })?;
            } else {
                let rolling = plan
                    .rolling
                    .as_deref()
                    .map(|plan| {
                        self.database
                            .rolling_clocks
                            .get(&view.plan.inputs[0].id)
                            .copied()
                            .map(|clock| (*plan, clock))
                            .ok_or_else(super::rolling::clock_required)
                    })
                    .transpose()?;
                visit(&plan.inputs[0].id, &mut |row| {
                    count(&mut self.work.view_input_rows)?;
                    let mut work = state.work();
                    if let Some(window) = plan.window.as_deref() {
                        work.charge(1)?;
                        let watermark = self
                            .database
                            .window_frontiers
                            .get(&plan.inputs[0].id)
                            .copied();
                        if window.geometry.phase(window.bounds(row)?, watermark)
                            == crate::window::WindowPhase::Expired
                        {
                            return Ok(());
                        }
                    }
                    if let Some((rolling, clock)) = rolling {
                        let index = view.rolling.as_mut().expect("initialized rolling index");
                        let primary = plan.inputs[0].schema.primary_key();
                        if !index.restore(row, rolling, primary, clock, &mut work, &mut state)? {
                            return Ok(());
                        }
                    }
                    restore_output(plan, aggregate, result, row, &mut state, work)
                })?;
            }
            if let Some(aggregate) = aggregate {
                aggregate.restore_result(plan, result, &mut state)?;
            }
            self.work.result_rows = self
                .work
                .result_rows
                .checked_add(result.rows().len() as u64)
                .ok_or_else(|| {
                    Error::new("COUNTER_OVERFLOW", "reconstruction result count overflow")
                })?;
            self.database.views.insert(id, view);
        }
        // One final cross-check guards the incremental accounting. No row path
        // traverses or copies the already reconstructed complete state.
        let actual = self.database.estimated_bytes();
        if actual > state.bytes {
            return Err(Error::new(
                "INVARIANT_VIOLATION",
                "rebuild allocation estimate drift",
            ));
        }
        self.database.check_memory()?;
        self.database.commit = cut;
        self.database.root = Arc::new(());
        Ok((self.database, self.work))
    }
}
fn restore_output(
    plan: &Plan,
    aggregate: &mut Option<AggregateState>,
    result: &mut Relation,
    row: &Row,
    state: &mut RebuildBudget,
    mut work: WorkBudget,
) -> Result<()> {
    if !crate::operators::restore_keep(row, plan, &mut work)? {
        return Ok(());
    }
    if let Some(aggregate) = aggregate {
        return aggregate.restore_row(row, plan, state, &mut work);
    }
    let output = project_row(row, plan, &mut work)?;
    result.restore_add(output, 1, state, &mut work)
}
impl Database {
    pub(crate) fn checkpoint_views(
        &self,
    ) -> impl Iterator<Item = (&str, u64, &[Column], &Relation)> {
        self.views.iter().map(|(id, view)| {
            (
                id.as_str(),
                view.generation,
                view.plan.output_schema.as_slice(),
                &view.result,
            )
        })
    }
    pub(crate) fn checkpoint_tables(&self) -> impl Iterator<Item = (&str, &TableRows)> {
        self.tables
            .iter()
            .map(|(id, table)| (id.as_str(), &table.rows))
    }
}
