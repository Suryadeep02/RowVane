use crate::{
    api::{TableInput, ViewInput, decode},
    client_submit::{Client, input_bytes, open_private_directory, read_session},
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{CatalogDefinition, CatalogOperation, DecimalU64, Id, TableDefinition},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format_version: String,
    tables: Vec<TableInput>,
    views: Vec<ViewInput>,
}

impl Manifest {
    fn read(path: &Path) -> Result<Self> {
        let bad = || {
            Error::new(
                "CATALOG_MANIFEST",
                "provide a version 1 catalog manifest within 1 MiB",
            )
        };
        let bytes = input_bytes(path, BODY_LIMIT).map_err(|_| bad())?;
        let manifest: Self = decode(&bytes).map_err(|_| bad())?;
        if manifest.format_version != "1" {
            return Err(bad());
        }
        let mut ids = BTreeSet::new();
        if manifest
            .tables
            .iter()
            .map(|table| &table.table_id)
            .chain(manifest.views.iter().map(|view| &view.view_id))
            .any(|id| !ids.insert(id))
        {
            return Err(Error::new(
                "CATALOG_MANIFEST",
                "table and view IDs must be unique in the manifest",
            ));
        }
        Ok(manifest)
    }
}

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    lifecycle: String,
    published_commit: DecimalU64,
    authority_epoch: Option<Id>,
}

#[derive(Deserialize)]
pub(crate) struct Catalog {
    instance_id: Id,
    pub(crate) published_commit: DecimalU64,
    operations: Vec<RecordedDefinition>,
    tables: Vec<CurrentTable>,
    views: Vec<CurrentView>,
}

#[derive(Deserialize)]
struct RecordedDefinition {
    catalog_id: Id,
    operation: CatalogOperation,
    definition: CatalogDefinition,
}

#[derive(Deserialize)]
struct CurrentTable {
    table_id: Id,
    schema_version: DecimalU64,
    definition: TableDefinition,
}

#[derive(Deserialize)]
struct CurrentView {
    view_id: Id,
    name: Identifier,
    sql: String,
    generation: DecimalU64,
}

impl Catalog {
    pub(crate) fn effective_table(&self, id: &Id) -> Option<(&TableDefinition, DecimalU64)> {
        if let Some(table) = self.tables.iter().find(|table| &table.table_id == id) {
            return Some((&table.definition, table.schema_version));
        }
        let original = self
            .operations
            .iter()
            .find(|entry| &entry.catalog_id == id)?;
        match &original.definition {
            CatalogDefinition::Table(table)
                if original.operation == CatalogOperation::CreateTable =>
            {
                Some((table, DecimalU64::new(1)))
            }
            _ => None,
        }
    }

    fn contains_table(&self, input: &TableInput) -> Result<bool> {
        if self
            .tables
            .iter()
            .any(|table| table.table_id == input.table_id)
        {
            return Err(conflict(&input.table_id));
        }
        let Some(record) = self
            .operations
            .iter()
            .find(|record| record.catalog_id == input.table_id)
        else {
            return Ok(false);
        };
        if record.operation != CatalogOperation::CreateTable
            || !matches!(&record.definition, CatalogDefinition::Table(definition) if definition == &input.definition)
        {
            return Err(conflict(&input.table_id));
        }
        Ok(true)
    }

    fn contains_view(&self, input: &ViewInput) -> Result<bool> {
        let current = self.views.iter().find(|view| view.view_id == input.view_id);
        let original = self
            .operations
            .iter()
            .find(|record| record.catalog_id == input.view_id);
        if current.is_none() && original.is_none() {
            return Ok(false);
        }
        if !original.is_some_and(|record| {
            record.operation == CatalogOperation::RegisterView
                && matches!(&record.definition, CatalogDefinition::View(definition)
                    if definition.name == input.name && definition.sql == input.sql)
        }) || !current.is_some_and(|view| {
            view.generation.get() == 1 && view.name == input.name && view.sql == input.sql
        }) {
            return Err(conflict(&input.view_id));
        }
        Ok(true)
    }

    pub(crate) fn check(&self, instance: &Id, minimum: DecimalU64) -> Result<()> {
        if &self.instance_id != instance || self.published_commit < minimum {
            return Err(incompatible());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Receipt {
    instance_id: Id,
    published_commit: DecimalU64,
    commit_id: DecimalU64,
    outcome: String,
    replayed_receipt: bool,
    table_id: Option<Id>,
    view_id: Option<Id>,
}

#[derive(Serialize)]
pub(crate) struct Report {
    instance_id: Id,
    published_commit: DecimalU64,
    applied: usize,
    unchanged: usize,
}

impl Report {
    fn record(&mut self, reply: Receipt, table: Option<&Id>, view: Option<&Id>) -> Result<()> {
        if reply.instance_id != self.instance_id
            || reply.outcome != "committed"
            || reply.table_id.as_ref() != table
            || reply.view_id.as_ref() != view
            || reply.commit_id.get() == 0
            || reply.commit_id > reply.published_commit
            || reply.published_commit < self.published_commit
            || (!reply.replayed_receipt && reply.commit_id <= self.published_commit)
        {
            return Err(incompatible());
        }
        self.published_commit = reply.published_commit;
        self.applied += usize::from(!reply.replayed_receipt);
        self.unchanged += usize::from(reply.replayed_receipt);
        Ok(())
    }
}

pub(crate) async fn apply(runtime_path: &Path, manifest_path: &Path) -> Result<Report> {
    let manifest = Manifest::read(manifest_path)?;
    let runtime = open_private_directory(runtime_path)?;
    let mut client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 || status.lifecycle != "ready" {
        return Err(Error::new(
            "CATALOG_UNAVAILABLE",
            "catalog setup needs a ready daemon",
        ));
    }
    client.write_epoch = status.authority_epoch;
    let catalog: Catalog = client.checked_catalog().await?;
    catalog.check(&status.instance_id, status.published_commit)?;
    let tables = manifest
        .tables
        .iter()
        .map(|table| catalog.contains_table(table))
        .collect::<Result<Vec<_>>>()?;
    let views = manifest
        .views
        .iter()
        .map(|view| catalog.contains_view(view))
        .collect::<Result<Vec<_>>>()?;
    let mut report = Report {
        instance_id: status.instance_id,
        published_commit: catalog.published_commit,
        applied: 0,
        unchanged: 0,
    };
    for (table, present) in manifest.tables.iter().zip(tables) {
        if present {
            report.unchanged += 1;
        } else {
            let reply = client
                .checked_post("/api/v1/catalog/tables", table)
                .await
                .map_err(write_error)?;
            report.record(reply, Some(&table.table_id), None)?;
        }
    }
    for (view, present) in manifest.views.iter().zip(views) {
        if present {
            report.unchanged += 1;
        } else {
            let reply = client
                .checked_post("/api/v1/catalog/views", view)
                .await
                .map_err(write_error)?;
            report.record(reply, None, Some(&view.view_id))?;
        }
    }
    let verified: Catalog = client.checked_catalog().await?;
    verified.check(&report.instance_id, report.published_commit)?;
    for table in &manifest.tables {
        if !verified.contains_table(table)? {
            return Err(incompatible());
        }
    }
    for view in &manifest.views {
        if !verified.contains_view(view)? {
            return Err(incompatible());
        }
    }
    report.published_commit = verified.published_commit;
    Ok(report)
}

fn conflict(id: &Id) -> Error {
    Error::new(
        "CATALOG_CONFLICT",
        format!(
            "catalog ID {} already has a different or changed definition",
            id.as_str()
        ),
    )
}

fn write_error(error: Error) -> Error {
    if matches!(
        error.code.as_str(),
        "CLIENT_NETWORK" | "CLIENT_PROTOCOL" | "OUTCOME_UNKNOWN"
    ) {
        return Error::new(
            "CATALOG_OUTCOME_UNKNOWN",
            "a catalog write may have committed; rerun the same manifest to continue",
        );
    }
    error
}

fn incompatible() -> Error {
    Error::new(
        "CATALOG_PROTOCOL",
        "the daemon did not confirm the expected catalog and commit",
    )
}
