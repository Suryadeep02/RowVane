use super::{memory, state::EngineCandidate, *};
use crate::{Error, Identifier, Result, canonical, operators::WorkBudget, sql::Plan};
use std::sync::Arc;
impl DurableState {
    pub fn prepare_table(&self, id: Id, definition: TableDefinition) -> Result<DurablePreparation> {
        self.prepare_table_mode(id, definition, false)
    }
    pub(super) fn prepare_table_mode(
        &self,
        id: Id,
        definition: TableDefinition,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        if let Some(previous) = self.catalog.get(&id).map(Arc::as_ref) {
            if let Transition::Catalog(previous) = previous
                && let CatalogDefinition::Table(table) = &previous.definition
                && table == &definition
                && previous.operation == CatalogOperation::CreateTable
            {
                return Ok(DurablePreparation::Existing(DurableReceipt::Catalog(
                    previous.receipt.clone(),
                )));
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "catalog ID has a different immutable definition",
            ));
        }
        let commit = self
            .commit()
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let version = definition.catalog_version();
        let transition = Transition::Catalog(CatalogPayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            operation: CatalogOperation::CreateTable,
            catalog_id: id.clone(),
            definition: CatalogDefinition::Table(definition),
            receipt: CommitReceipt {
                commit: DecimalU64::new(commit),
            },
        });
        let mut budget = self.budget(recovery)?;
        budget.reserve_bytes(memory::transition(&transition).saturating_add(128))?;
        let Transition::Catalog(payload) = &transition else {
            unreachable!()
        };
        let CatalogDefinition::Table(definition) = &payload.definition else {
            unreachable!()
        };
        // Schema validation owns a column clone and uniqueness sets. Reserve
        // them before validate() can materialize either representation.
        budget.reserve_bytes(
            definition
                .columns
                .iter()
                .map(|c| {
                    (std::mem::size_of::<crate::Column>() + 192 + c.name.as_str().len() * 2) as u64
                })
                .fold(0, u64::saturating_add),
        )?;
        transition.validate()?;
        let Transition::Catalog(payload) = &transition else {
            unreachable!()
        };
        let CatalogDefinition::Table(definition) = &payload.definition else {
            unreachable!()
        };
        let engine = self.database.prepare_table(
            id.as_str(),
            definition.name.clone(),
            definition.schema()?,
            &self.core_limits(&budget, recovery),
        )?;
        budget.reserve_bytes(engine.staged_bytes)?;
        budget.charge(engine.work_units)?;
        let transition = Arc::new(transition);
        let mut catalog = self.catalog.clone();
        catalog.insert(id, transition.clone());
        self.finish(
            EngineCandidate::Catalog(engine),
            transition,
            catalog,
            self.producers.clone(),
            budget,
        )
    }
    pub fn prepare_view(
        &self,
        id: Id,
        name: Identifier,
        sql: String,
    ) -> Result<DurablePreparation> {
        self.prepare_view_mode(id, name, sql, false)
    }
    pub(super) fn prepare_view_mode(
        &self,
        id: Id,
        name: Identifier,
        sql: String,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        if let Some(previous) = self.catalog.get(&id).map(Arc::as_ref) {
            if let Transition::Catalog(previous) = previous
                && let CatalogDefinition::View(view) = &previous.definition
                && view.name == name
                && view.sql == sql
                && previous.operation == CatalogOperation::RegisterView
            {
                return Ok(DurablePreparation::Existing(DurableReceipt::Catalog(
                    previous.receipt.clone(),
                )));
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "catalog ID has a different immutable definition",
            ));
        }
        let mut budget = self.budget(recovery)?;
        budget.reserve_bytes((sql.capacity() + name.as_str().len() + 256) as u64)?;
        let engine = self.database.prepare_view(
            id.as_str(),
            name.clone(),
            &sql,
            &self.core_limits(&budget, recovery),
        )?;
        budget.reserve_bytes(engine.staged_bytes)?;
        budget.charge(engine.work_units)?;
        let plan = engine.database().view_plan(id.as_str())?;
        self.require_window_source(plan, None)?;
        let definition = bound_definition(plan, name, sql, &mut budget)?;
        let version = definition.catalog_version("1");
        let transition = Arc::new(Transition::Catalog(CatalogPayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            operation: CatalogOperation::RegisterView,
            catalog_id: id.clone(),
            definition: CatalogDefinition::View(definition),
            receipt: CommitReceipt {
                commit: DecimalU64::new(engine.receipt().commit),
            },
        }));
        let mut catalog = self.catalog.clone();
        catalog.insert(id, transition.clone());
        self.finish(
            EngineCandidate::Catalog(engine),
            transition,
            catalog,
            self.producers.clone(),
            budget,
        )
    }

    pub fn prepare_view_lifecycle(
        &self,
        request: ViewLifecycleRequest,
    ) -> Result<DurablePreparation> {
        self.prepare_view_lifecycle_mode(request, false, None, || Ok(()))
    }

    fn require_window_source(&self, plan: &crate::sql::Plan, replaced: Option<&str>) -> Result<()> {
        if (plan.window.is_some() || plan.rolling.is_some())
            && !self.owns_source_table(&plan.inputs[0].id)
        {
            return Err(Error::new(
                "WINDOW_SOURCE_REQUIRED",
                "a durable window view requires a registered source",
            ));
        }
        for source in self.sources.values().filter(|source| {
            source.registration.definition.retention == SourceRetention::WindowOnly
        }) {
            let table = source.registration.definition.table_id.as_str();
            if plan.inputs.iter().any(|input| input.id == table) {
                let Some(window) = plan.window.as_deref() else {
                    return Err(Error::new(
                        "WINDOW_ONLY_SOURCE",
                        "this source only supports event-time window views",
                    ));
                };
                if source.retired_count > 0
                    && !self.database.windows_on(table).any(|previous| {
                        window.input_column == previous.input_column
                            && window.geometry.retains_no_more_than(previous.geometry)
                    })
                {
                    return Err(Error::new(
                        "WINDOW_RETENTION_INCOMPATIBLE",
                        "this view would require retired source rows",
                    ));
                }
            } else if source.retired_count > 0
                && let Some(id) = replaced
            {
                let previous = self.database.view_plan(id)?;
                if previous.inputs[0].id == table && self.database.windows_on(table).count() == 1 {
                    return Err(Error::new(
                        "WINDOW_RETENTION_INCOMPATIBLE",
                        "a source with retired rows needs its last dependent window",
                    ));
                }
            }
        }
        self.database.require_rolling_clock(plan)
    }

    pub(crate) fn prepare_view_lifecycle_mode(
        &self,
        request: ViewLifecycleRequest,
        recovery: bool,
        disk_rows: Option<crate::database::BuildRows<'_>>,
        before_staging: impl FnOnce() -> Result<()>,
    ) -> Result<DurablePreparation> {
        let (view_id, operation_id, sql) = match &request {
            ViewLifecycleRequest::Build(body) => (&body.view_id, &body.operation_id, &body.sql),
            ViewLifecycleRequest::Replace(body) => (&body.view_id, &body.operation_id, &body.sql),
        };
        let original = self.catalog.get(view_id).map(Arc::as_ref);
        for recorded in [original, self.replacements.get(view_id).map(Arc::as_ref)]
            .into_iter()
            .flatten()
        {
            if let Transition::ViewLifecycle(recorded) = recorded
                && recorded.receipt.operation_id == *operation_id
            {
                if recorded.request == request {
                    return Ok(DurablePreparation::Existing(DurableReceipt::ViewLifecycle(
                        recorded.receipt.clone(),
                    )));
                }
                return Err(Error::new(
                    "IDEMPOTENCY_CONFLICT",
                    "view operation ID already has a different request",
                ));
            }
        }
        request.validate()?;
        before_staging()?;
        let id = view_id.as_str();
        match &request {
            ViewLifecycleRequest::Build(body) => self
                .database
                .check_expected_commit(body.expected_commit.map(DecimalU64::get))?,
            ViewLifecycleRequest::Replace(body) => self.database.check_view_replacement(
                id,
                body.expected_generation.get(),
                body.expected_commit.map(DecimalU64::get),
            )?,
        }
        let mut budget = self.budget(recovery)?;
        let json = canonical::metrics::serialized(
            &request,
            crate::journal::MAX_FRAME_BYTES - 96,
            self.limits.max_staged_bytes,
        )?;
        budget.reserve_bytes(
            memory::lifecycle_request(&request)
                .saturating_add(json.working_bytes())
                .saturating_add((std::mem::size_of::<ViewLifecyclePayload>() + 384) as u64),
        )?;
        let request_sha256 = request.fingerprint()?;
        let rows = if let Some((reader_bytes, visit)) = disk_rows {
            budget.reserve_bytes(reader_bytes)?;
            Some(visit)
        } else {
            None
        };
        let available = self.core_limits(&budget, recovery);
        let (engine, name) = match &request {
            ViewLifecycleRequest::Build(body) => (
                self.database.prepare_loaded_view(
                    id,
                    body.name.clone(),
                    sql,
                    body.expected_commit.map(DecimalU64::get),
                    &available,
                    rows,
                )?,
                &body.name,
            ),
            ViewLifecycleRequest::Replace(body) => (
                self.database.prepare_view_replacement(
                    id,
                    body.expected_generation.get(),
                    sql,
                    body.expected_commit.map(DecimalU64::get),
                    &available,
                    rows,
                )?,
                &original
                    .and_then(Transition::view_definition)
                    .ok_or_else(|| Error::new("UNKNOWN_VIEW", "view creation record not found"))?
                    .name,
            ),
        };
        budget.reserve_bytes(engine.staged_bytes)?;
        budget.charge(engine.work_units)?;
        budget.reserve_bytes((name.as_str().len() + sql.len()) as u64)?;
        let plan = engine.database().view_plan(id)?;
        self.require_window_source(
            plan,
            matches!(request, ViewLifecycleRequest::Replace(_)).then_some(id),
        )?;
        let definition = bound_definition(plan, name.clone(), sql.clone(), &mut budget)?;
        let receipt = ViewLifecycleReceipt {
            operation_id: operation_id.clone(),
            view_id: view_id.clone(),
            commit: DecimalU64::new(engine.receipt().commit),
            generation: DecimalU64::new(engine.database().snapshot_ref(id)?.generation),
        };
        let mut catalog = self.catalog.clone();
        let create = matches!(request, ViewLifecycleRequest::Build(_));
        let version = definition.catalog_version(view_lifecycle::VERSION);
        let transition = Arc::new(Transition::ViewLifecycle(Box::new(ViewLifecyclePayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            request,
            request_sha256,
            definition,
            receipt: receipt.clone(),
        })));
        if create {
            catalog.insert(receipt.view_id, transition.clone());
        }
        self.finish(
            EngineCandidate::Catalog(engine),
            transition,
            catalog,
            self.producers.clone(),
            budget,
        )
    }
}

fn bound_definition(
    plan: &Plan,
    name: Identifier,
    sql: String,
    budget: &mut WorkBudget,
) -> Result<ViewDefinition> {
    budget.reserve_bytes(
        (plan.inputs.len() * 80) as u64 + crate::memory::columns(&plan.output_schema),
    )?;
    Ok(ViewDefinition {
        name,
        sql,
        bound_table_ids: plan
            .inputs
            .iter()
            .map(|input| Id::new(&input.id))
            .collect::<Result<_>>()?,
        output_schema: plan
            .output_schema
            .iter()
            .map(|column| ResultColumn {
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect(),
        plan_semantic_version: plan.semantic_version().into(),
    })
}
