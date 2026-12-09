use super::{
    CatalogDefinition, DecimalU64, DurablePreparation, DurableReceipt, DurableState, Id,
    StoredColumn, TableDefinition, Transition, memory, state::EngineCandidate,
};
use crate::{Column, Error, Result, Value};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(super) const VERSION: &str = "10";

impl super::Request {
    pub(super) fn validate_schema_version_shape(&self) -> Result<()> {
        if self.schema_versions.iter().any(|(id, version)| {
            version.get() == 0
                || !self
                    .operations
                    .iter()
                    .any(|operation| operation.table_id() == id.as_str())
        }) {
            return Err(Error::new(
                "INVALID_SCHEMA_VERSION",
                "each schema version must name a table in this transaction",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_schema_versions(
        &self,
        mut current_version: impl FnMut(&str) -> Result<u64>,
    ) -> Result<()> {
        self.validate_schema_version_shape()?;
        for operation in &self.operations {
            let table = operation.table_id();
            let expected = self
                .schema_versions
                .get(table)
                .map_or(1, |version| version.get());
            if current_version(table)? != expected {
                return Err(Error::new(
                    "SCHEMA_VERSION_STALE",
                    "table schema version changed",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AddColumnRequest {
    pub operation_id: Id,
    pub table_id: Id,
    pub expected_schema_version: DecimalU64,
    pub column: StoredColumn,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaMigrationReceipt {
    pub operation_id: Id,
    pub table_id: Id,
    pub schema_version: DecimalU64,
    pub commit: DecimalU64,
}

pub struct SchemaMigrationCheck {
    pub receipt: SchemaMigrationReceipt,
    pub already_committed: bool,
    pub row_count: DecimalU64,
    pub work_units: Option<DecimalU64>,
    pub staged_bytes_estimate: Option<DecimalU64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaMigrationPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub request: AddColumnRequest,
    pub receipt: SchemaMigrationReceipt,
}

impl AddColumnRequest {
    pub(crate) fn column(&self) -> Column {
        Column {
            name: self.column.name.clone(),
            data_type: self.column.data_type,
            nullable: self.column.nullable,
        }
    }
}

impl SchemaMigrationPayload {
    pub(super) fn validate(&self) -> Result<()> {
        super::validate::versions(&self.payload_version, &self.semantic_version, VERSION)?;
        let request = &self.request;
        let receipt = &self.receipt;
        if request.expected_schema_version.get() == 0
            || request.expected_schema_version.get().checked_add(1)
                != Some(receipt.schema_version.get())
            || request.operation_id != receipt.operation_id
            || request.table_id != receipt.table_id
            || receipt.commit.get() == 0
        {
            return Err(Error::new(
                "INVALID_DURABLE_PAYLOAD",
                "invalid additive schema migration record",
            ));
        }
        Ok(())
    }
}

pub(super) fn payload_bytes(payload: &SchemaMigrationPayload) -> u64 {
    768 + payload.request.column.name.as_str().len() as u64
        + payload
            .request
            .default
            .as_ref()
            .map_or(0, crate::memory::value)
}

impl DurableState {
    pub fn table_schema_version(&self, table_id: &Id) -> Result<DecimalU64> {
        self.database
            .table_schema_version(table_id.as_str())
            .map(DecimalU64::new)
    }

    pub fn current_table_definition(&self, table_id: &Id) -> Result<TableDefinition> {
        table_definition_at(&self.catalog, table_id, self.commit())
            .map(|(_, definition)| definition)
    }

    pub fn schema_migration_receipt(
        &self,
        request: &AddColumnRequest,
    ) -> Result<Option<&SchemaMigrationReceipt>> {
        match self.catalog.get(&request.operation_id).map(Arc::as_ref) {
            Some(Transition::SchemaMigration(previous)) if &previous.request == request => {
                Ok(Some(&previous.receipt))
            }
            Some(_) => Err(Error::new(
                "MIGRATION_CONFLICT",
                "migration ID already has another definition",
            )),
            None => Ok(None),
        }
    }

    pub(crate) fn prepare_schema_migration(
        &self,
        request: AddColumnRequest,
        recovery: bool,
        before_staging: impl FnOnce() -> Result<()>,
    ) -> Result<DurablePreparation> {
        let limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        self.prepare_schema_migration_with_limits(request, limits, before_staging)
    }

    pub fn check_schema_migration(
        &self,
        request: AddColumnRequest,
        max_work: u64,
        max_staged_bytes: u64,
    ) -> Result<SchemaMigrationCheck> {
        let mut limits = self.limits.clone();
        limits.max_work = limits.max_work.min(max_work);
        limits.max_staged_bytes = limits.max_staged_bytes.min(max_staged_bytes);
        let pending = self.prepare_schema_migration_with_limits(request, limits, || Ok(()))?;
        let (receipt, work_units, staged_bytes_estimate) = match &pending {
            DurablePreparation::Existing(receipt) => (receipt, None, None),
            DurablePreparation::Pending(candidate) => (
                candidate.receipt(),
                Some(DecimalU64::new(candidate.work_units())),
                Some(DecimalU64::new(candidate.staged_bytes_estimate())),
            ),
        };
        let DurableReceipt::SchemaMigration(receipt) = receipt else {
            return Err(Error::new(
                "INVARIANT_VIOLATION",
                "invalid prepared migration receipt",
            ));
        };
        let rows = self.database.table_row_count(receipt.table_id.as_str())?;
        Ok(SchemaMigrationCheck {
            receipt: receipt.clone(),
            already_committed: work_units.is_none(),
            row_count: DecimalU64::new(rows as u64),
            work_units,
            staged_bytes_estimate,
        })
    }

    fn prepare_schema_migration_with_limits(
        &self,
        request: AddColumnRequest,
        limits: crate::limits::Limits,
        before_staging: impl FnOnce() -> Result<()>,
    ) -> Result<DurablePreparation> {
        if self.database.uses_cold_rows() {
            return Err(Error::new(
                "UNSUPPORTED_STORAGE_FORMAT",
                "schema migration requires in-memory base state",
            ));
        }
        if let Some(receipt) = self.schema_migration_receipt(&request)? {
            return Ok(DurablePreparation::Existing(
                DurableReceipt::SchemaMigration(receipt.clone()),
            ));
        }
        if self.table_schema_version(&request.table_id)? != request.expected_schema_version {
            return Err(Error::new(
                "SCHEMA_VERSION_STALE",
                "table schema version changed",
            ));
        }
        before_staging()?;
        let mut budget = self.budget_with_limits(&limits)?;
        budget.charge(self.catalog.len() as u64)?;
        if column_id_exists(&self.catalog, &request.table_id, &request.column.column_id) {
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "column ID already belongs to the table",
            ));
        }
        let engine = self.database.prepare_add_column(
            request.table_id.as_str(),
            request.expected_schema_version.get(),
            request.column(),
            request.default.clone(),
            &Self::remaining_limits(&budget, limits),
        )?;
        budget.reserve_bytes(engine.staged_bytes)?;
        budget.charge(engine.work_units)?;
        let id = request.operation_id.clone();
        let receipt = SchemaMigrationReceipt {
            operation_id: id.clone(),
            table_id: request.table_id.clone(),
            schema_version: DecimalU64::new(
                engine
                    .database()
                    .table_schema_version(request.table_id.as_str())?,
            ),
            commit: DecimalU64::new(engine.receipt().commit),
        };
        let transition = Arc::new(Transition::SchemaMigration(Box::new(
            SchemaMigrationPayload {
                payload_version: VERSION.into(),
                semantic_version: VERSION.into(),
                request,
                receipt,
            },
        )));
        budget.reserve_bytes(memory::transition(&transition))?;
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

pub(super) fn column_id_exists(
    catalog: &std::collections::BTreeMap<Id, Arc<Transition>>,
    table_id: &Id,
    column_id: &Id,
) -> bool {
    catalog.values().any(|entry| match entry.as_ref() {
        Transition::Catalog(payload) if &payload.catalog_id == table_id => {
            matches!(&payload.definition, CatalogDefinition::Table(table) if
                table.columns.iter().any(|column| &column.column_id == column_id))
        }
        Transition::SchemaMigration(payload) => {
            &payload.request.table_id == table_id && &payload.request.column.column_id == column_id
        }
        _ => false,
    })
}

pub(super) fn table_definition_at(
    catalog: &std::collections::BTreeMap<Id, Arc<Transition>>,
    table_id: &Id,
    cut: u64,
) -> Result<(u64, TableDefinition)> {
    let Some(Transition::Catalog(created)) = catalog.get(table_id).map(Arc::as_ref) else {
        return Err(Error::new("UNKNOWN_TABLE", "migration table not found"));
    };
    let CatalogDefinition::Table(table) = &created.definition else {
        return Err(Error::new(
            "UNKNOWN_TABLE",
            "migration target is not a table",
        ));
    };
    if created.receipt.commit.get() > cut {
        return Err(Error::new(
            "UNKNOWN_TABLE",
            "table did not exist at the requested cut",
        ));
    }
    let additions = schema_additions(catalog, table_id, cut);
    let mut definition = table.clone();
    let version = additions
        .last()
        .map_or(1, |payload| payload.receipt.schema_version.get());
    definition.columns.extend(
        additions
            .into_iter()
            .map(|payload| payload.request.column.clone()),
    );
    Ok((version, definition))
}

pub(super) fn schema_additions<'a>(
    catalog: &'a std::collections::BTreeMap<Id, Arc<Transition>>,
    table: &Id,
    cut: u64,
) -> Vec<&'a SchemaMigrationPayload> {
    let mut additions: Vec<_> = catalog
        .values()
        .filter_map(|entry| match entry.as_ref() {
            Transition::SchemaMigration(payload)
                if &payload.receipt.table_id == table && payload.receipt.commit.get() <= cut =>
            {
                Some(payload.as_ref())
            }
            _ => None,
        })
        .collect();
    additions.sort_unstable_by_key(|payload| payload.receipt.schema_version);
    additions
}
