use super::{memory, state::EngineCandidate, *};
use crate::{Error, Identifier, Result};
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
        if let Some(Transition::Catalog(previous)) = self.catalog.get(&id).map(Arc::as_ref) {
            if let CatalogDefinition::Table(table) = &previous.definition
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
        let transition = Transition::Catalog(CatalogPayload {
            payload_version: "1".into(),
            semantic_version: "1".into(),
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
        if let Some(Transition::Catalog(previous)) = self.catalog.get(&id).map(Arc::as_ref) {
            if let CatalogDefinition::View(view) = &previous.definition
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
        budget.reserve_bytes(
            (plan.inputs.len() * 80) as u64 + crate::memory::columns(&plan.output_schema),
        )?;
        let definition = ViewDefinition {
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
                .map(|c| ResultColumn {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                })
                .collect(),
            plan_semantic_version: "1".into(),
        };
        let transition = Arc::new(Transition::Catalog(CatalogPayload {
            payload_version: "1".into(),
            semantic_version: "1".into(),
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
}
