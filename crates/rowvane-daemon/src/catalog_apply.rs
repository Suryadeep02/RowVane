use crate::{
    api::{SourceInput, TableInput, ViewInput, decode},
    client_submit::{Client, input_bytes, open_private_directory, read_session},
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{
        CatalogDefinition, CatalogOperation, DecimalU64, Id, MAX_SOURCES, SourceDefinition,
        SourceMode, SourceRetention, TableDefinition,
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path};

#[derive(Deserialize)]
#[serde(tag = "format_version", deny_unknown_fields)]
enum ManifestFormat {
    #[serde(rename = "1")]
    TablesAndViews {
        tables: Vec<TableInput>,
        views: Vec<ViewInput>,
    },
    #[serde(rename = "2")]
    WithSources {
        tables: Vec<TableInput>,
        sources: Vec<SourceInput>,
        views: Vec<ViewInput>,
    },
}

struct Manifest {
    tables: Vec<TableInput>,
    sources: Vec<SourceInput>,
    views: Vec<ViewInput>,
}

impl Manifest {
    fn read(path: &Path) -> Result<Self> {
        let bad = || {
            Error::new(
                "CATALOG_MANIFEST",
                "provide a version 1 or 2 catalog manifest within 1 MiB",
            )
        };
        let bytes = input_bytes(path, BODY_LIMIT).map_err(|_| bad())?;
        let manifest = match decode(&bytes).map_err(|_| bad())? {
            ManifestFormat::TablesAndViews { tables, views } => Self {
                tables,
                sources: Vec::new(),
                views,
            },
            ManifestFormat::WithSources {
                tables,
                sources,
                views,
            } => Self {
                tables,
                sources,
                views,
            },
        };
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
        let mut source_ids = BTreeSet::new();
        let mut source_tables = BTreeSet::new();
        if manifest.sources.len() > MAX_SOURCES
            || manifest.sources.iter().any(|source| {
                !source_ids.insert(&source.source_id)
                    || !source_tables.insert(&source.definition.table_id)
                    || source.definition.validate().is_err()
            })
        {
            return Err(Error::new(
                "CATALOG_MANIFEST",
                "use valid source definitions with unique source IDs and target tables",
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
    #[serde(default)]
    capabilities: Vec<String>,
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

#[derive(Deserialize)]
struct SourceInventory {
    instance_id: Id,
    published_commit: DecimalU64,
    sources: Vec<PublishedSource>,
}

#[derive(Deserialize)]
struct PublishedSource {
    source_id: Id,
    table_id: Id,
    mode: SourceMode,
    retention: SourceRetention,
    partitions: Vec<PublishedPartition>,
}

#[derive(Deserialize)]
struct PublishedPartition {
    partition: usize,
}

impl PublishedSource {
    fn definition(&self) -> SourceDefinition {
        SourceDefinition {
            table_id: self.table_id.clone(),
            partitions: self.partitions.len() as u32,
            mode: self.mode,
            retention: self.retention,
        }
    }
}

impl SourceInventory {
    fn check(&self, instance: &Id, minimum: DecimalU64) -> Result<()> {
        if &self.instance_id != instance
            || self.published_commit < minimum
            || self.sources.len() > MAX_SOURCES
        {
            return Err(incompatible());
        }
        let mut ids = BTreeSet::new();
        let mut tables = BTreeSet::new();
        for source in &self.sources {
            if !ids.insert(&source.source_id)
                || !tables.insert(&source.table_id)
                || source.definition().validate().is_err()
                || source
                    .partitions
                    .iter()
                    .enumerate()
                    .any(|(index, part)| index != part.partition)
            {
                return Err(incompatible());
            }
        }
        Ok(())
    }

    fn contains_source(&self, input: &SourceInput) -> Result<bool> {
        for registered in &self.sources {
            if registered.source_id == input.source_id {
                if registered.definition() == input.definition {
                    return Ok(true);
                }
                return Err(conflict(&input.source_id));
            }
            if registered.table_id == input.definition.table_id {
                return Err(conflict(&input.source_id));
            }
        }
        Ok(false)
    }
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
    source_id: Option<Id>,
    view_id: Option<Id>,
}

#[derive(PartialEq)]
enum DefinitionId<'a> {
    Table(&'a Id),
    Source(&'a Id),
    View(&'a Id),
}

#[derive(Serialize)]
pub(crate) struct Report {
    instance_id: Id,
    published_commit: DecimalU64,
    applied: usize,
    unchanged: usize,
}

impl Report {
    fn record(&mut self, reply: Receipt, expected: DefinitionId<'_>) -> Result<()> {
        let actual = match (&reply.table_id, &reply.source_id, &reply.view_id) {
            (Some(id), None, None) => DefinitionId::Table(id),
            (None, Some(id), None) => DefinitionId::Source(id),
            (None, None, Some(id)) => DefinitionId::View(id),
            _ => return Err(incompatible()),
        };
        if reply.instance_id != self.instance_id
            || reply.outcome != "committed"
            || actual != expected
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

async fn read_definitions(
    client: &Client,
    instance: &Id,
    mut minimum: DecimalU64,
    include_sources: bool,
) -> Result<(Catalog, Option<SourceInventory>)> {
    for _ in 0..4 {
        let catalog: Catalog = client.checked_catalog().await?;
        catalog.check(instance, minimum)?;
        if !include_sources {
            return Ok((catalog, None));
        }
        let inventory: SourceInventory = client.checked_get("/api/v1/sources").await?;
        inventory.check(instance, catalog.published_commit)?;
        if inventory.published_commit == catalog.published_commit {
            return Ok((catalog, Some(inventory)));
        }
        minimum = inventory.published_commit;
    }
    Err(Error::new(
        "CATALOG_CUT_CHANGED",
        "catalog and sources moved during verification; rerun the same manifest",
    ))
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
    let include_sources = !manifest.sources.is_empty();
    if include_sources
        && !["ordered_sources", "source_inventory"]
            .iter()
            .all(|&needed| {
                status
                    .capabilities
                    .iter()
                    .any(|capability| capability == needed)
            })
    {
        return Err(Error::new(
            "CATALOG_UNAVAILABLE",
            "manifest sources need ordered sources and source inventory",
        ));
    }
    client.write_epoch = status.authority_epoch;
    let (catalog, inventory) = read_definitions(
        &client,
        &status.instance_id,
        status.published_commit,
        include_sources,
    )
    .await?;
    let tables = manifest
        .tables
        .iter()
        .map(|table| catalog.contains_table(table))
        .collect::<Result<Vec<_>>>()?;
    let sources = manifest
        .sources
        .iter()
        .map(|source| {
            let table = &source.definition.table_id;
            if catalog.effective_table(table).is_none()
                && !manifest.tables.iter().any(|input| &input.table_id == table)
            {
                return Err(Error::new(
                    "CATALOG_MANIFEST",
                    "source target table is missing",
                ));
            }
            inventory
                .as_ref()
                .ok_or_else(incompatible)?
                .contains_source(source)
        })
        .collect::<Result<Vec<_>>>()?;
    if inventory.as_ref().is_some_and(|inventory| {
        inventory.sources.len() + sources.iter().filter(|&&present| !present).count() > MAX_SOURCES
    }) {
        return Err(Error::new(
            "SOURCE_LIMIT",
            "manifest sources exceed workspace capacity",
        ));
    }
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
            report.record(reply, DefinitionId::Table(&table.table_id))?;
        }
    }
    for (source, present) in manifest.sources.iter().zip(sources) {
        if present {
            report.unchanged += 1;
        } else {
            let reply = client
                .checked_post("/api/v1/sources", source)
                .await
                .map_err(write_error)?;
            report.record(reply, DefinitionId::Source(&source.source_id))?;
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
            report.record(reply, DefinitionId::View(&view.view_id))?;
        }
    }
    let (verified, sources) = read_definitions(
        &client,
        &report.instance_id,
        report.published_commit,
        include_sources,
    )
    .await?;
    for table in &manifest.tables {
        if !verified.contains_table(table)? {
            return Err(incompatible());
        }
    }
    for source in &manifest.sources {
        if !sources
            .as_ref()
            .ok_or_else(incompatible)?
            .contains_source(source)?
        {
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
