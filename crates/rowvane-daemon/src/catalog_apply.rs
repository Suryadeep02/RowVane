use crate::{
    api::{SourceInput, TableInput, ViewInput, decode, source_enrollment},
    client_submit::{Client, input_bytes, open_private_directory, read_session},
    snapshot_export::ResultFile,
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{
        AddColumnRequest, CatalogDefinition, CatalogOperation, DecimalU64, DurableState, Id,
        MAX_SOURCES, RollingClockPosition, SchemaMigrationReceipt, SourceClock, SourceDefinition,
        SourceEnrollment, SourceEnrollmentState, SourceInventoryEntry, SourceMode, SourceRetention,
        TableDefinition, ViewDefinition, ViewLifecycleRequest,
    },
    sql,
    storage::{CommitOutcome, EngineStore, ReconciledWriteAuthority, RestoreStatus},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    path::Path,
};

#[derive(Deserialize, Serialize)]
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

pub(crate) struct Manifest {
    pub(crate) tables: Vec<TableInput>,
    pub(crate) sources: Vec<SourceInput>,
    pub(crate) views: Vec<ViewInput>,
}

#[derive(Serialize)]
pub(crate) struct InstalledCatalog {
    tables: usize,
    sources: usize,
    views: usize,
}

impl Manifest {
    pub(crate) fn install_fresh(self, store: &mut EngineStore) -> Result<InstalledCatalog> {
        if store.published_commit() != 0 {
            return Err(Error::new(
                "CATALOG_INITIALIZATION",
                "initialize the catalog in a fresh workspace",
            ));
        }
        let installed = InstalledCatalog {
            tables: self.tables.len(),
            sources: self.sources.len(),
            views: self.views.len(),
        };
        for table in self.tables {
            confirm_initialization(store.create_table(table.table_id, table.definition))?;
        }
        for source in self.sources {
            confirm_initialization(store.register_source(source.source_id, source.definition))?;
        }
        for view in self.views {
            confirm_initialization(store.register_view(view.view_id, view.name, view.sql))?;
        }
        let expected = installed.tables + installed.sources + installed.views;
        if store.published_commit() != expected as u64 {
            return Err(incomplete_initialization());
        }
        Ok(installed)
    }

    pub(crate) fn read(path: &Path) -> Result<Self> {
        let bytes = input_bytes(path, BODY_LIMIT).map_err(|_| invalid_manifest())?;
        Self::from_bytes(&bytes)
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > BODY_LIMIT {
            return Err(invalid_manifest());
        }
        let manifest = match decode(bytes).map_err(|_| invalid_manifest())? {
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

fn confirm_initialization(outcome: CommitOutcome) -> Result<()> {
    match outcome {
        CommitOutcome::Committed(_) => Ok(()),
        CommitOutcome::Rejected(error) => Err(error),
        CommitOutcome::Unknown(_) => Err(incomplete_initialization()),
    }
}

fn incomplete_initialization() -> Error {
    Error::new(
        "CATALOG_INITIALIZATION",
        "the catalog could not be committed in the staged workspace",
    )
}

fn invalid_manifest() -> Error {
    Error::new(
        "CATALOG_MANIFEST",
        "provide a version 1 or 2 catalog manifest within 1 MiB",
    )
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

pub(crate) enum TableSelector {
    Id(Id),
    Name(Identifier),
}

#[derive(Deserialize)]
struct CurrentView {
    view_id: Id,
    name: Identifier,
    sql: String,
    #[serde(default)]
    bound_table_ids: Vec<Id>,
    generation: DecimalU64,
}

#[derive(Deserialize)]
pub(crate) struct SourceInventory {
    instance_id: Id,
    pub(crate) run_id: Option<Id>,
    published_commit: DecimalU64,
    pub(crate) lineage: Option<SourceLineage>,
    sources: Vec<PublishedSource>,
    clocks: Option<Vec<PublishedClock>>,
    rolling_clocks: Option<Vec<PublishedRollingClock>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum SourceLineage {
    Original,
    Guarded { backup_index_sha256: String },
    Released { authority_epoch: Id },
}

impl SourceLineage {
    pub(crate) fn from_storage(
        restore: Option<&RestoreStatus>,
        authority: Option<&ReconciledWriteAuthority>,
    ) -> Self {
        if let Some(restored) = restore {
            Self::Guarded {
                backup_index_sha256: restored.backup_index_sha256.clone(),
            }
        } else if let Some(authority) = authority {
            Self::Released {
                authority_epoch: authority.epoch.clone(),
            }
        } else {
            Self::Original
        }
    }

    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Guarded {
                backup_index_sha256,
            } => crate::client_submit::is_digest(backup_index_sha256),
            Self::Original | Self::Released { .. } => true,
        }
    }
}

#[derive(Deserialize)]
struct PublishedSource {
    source_id: Id,
    table_id: Id,
    mode: SourceMode,
    retention: SourceRetention,
    epoch: Option<DecimalU64>,
    schema_version: Option<DecimalU64>,
    partitions: Vec<PublishedPartition>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishedClock {
    source_id: Id,
    clock: SourceClock,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PublishedRollingClock {
    source_id: Id,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    rolling_clock: Option<RollingClockPosition>,
}

impl PublishedRollingClock {
    pub(crate) fn capture<'a>(
        ids: impl Iterator<Item = &'a Id>,
        mut observe: impl FnMut(&Id) -> Result<Option<RollingClockPosition>>,
    ) -> Result<Vec<Self>> {
        ids.map(|source_id| {
            Ok(Self {
                source_id: source_id.clone(),
                rolling_clock: observe(source_id)?,
            })
        })
        .collect()
    }
}

#[derive(Deserialize)]
struct PublishedPartition {
    partition: usize,
    high_water: Option<DecimalU64>,
    partition_ended: Option<bool>,
}

pub(crate) struct InventoryPosition {
    pub(crate) epoch: DecimalU64,
    pub(crate) schema_version: DecimalU64,
    pub(crate) high_water: DecimalU64,
    pub(crate) partition_ended: bool,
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

    fn position(&self, part: &PublishedPartition) -> Result<InventoryPosition> {
        Ok(InventoryPosition {
            epoch: self.epoch.ok_or_else(incompatible)?,
            schema_version: self.schema_version.ok_or_else(incompatible)?,
            high_water: part.high_water.ok_or_else(incompatible)?,
            partition_ended: part.partition_ended.ok_or_else(incompatible)?,
        })
    }
}

impl SourceInventory {
    pub(crate) fn owns_table(&self, table: &Id) -> bool {
        self.sources.iter().any(|source| &source.table_id == table)
    }

    pub(crate) fn retention_of(&self, id: &Id) -> Option<SourceRetention> {
        self.sources
            .iter()
            .find(|source| &source.source_id == id)
            .map(|source| source.retention)
    }

    pub(crate) fn capture(
        state: &DurableState,
        instance: &Id,
        run: &Id,
        lineage: &SourceLineage,
        clocks: bool,
        rolling: bool,
    ) -> Result<Self> {
        let sources = state.source_inventory()?;
        let inventory = Self {
            run_id: Some(run.clone()),
            ..Self::from_offsets(instance, DecimalU64::new(state.commit()), lineage, &sources)
        };
        let inventory = if clocks {
            inventory.with_clocks(|source| state.source_clock(source))?
        } else {
            inventory
        };
        if rolling {
            return inventory.with_rolling_clocks(|source| state.source_rolling_clock(source));
        }
        Ok(inventory)
    }

    pub(crate) fn with_clocks(
        mut self,
        mut observe: impl FnMut(&Id) -> Result<SourceClock>,
    ) -> Result<Self> {
        self.clocks = Some(
            self.sources
                .iter()
                .map(|source| {
                    Ok(PublishedClock {
                        source_id: source.source_id.clone(),
                        clock: observe(&source.source_id)?,
                    })
                })
                .collect::<Result<_>>()?,
        );
        Ok(self)
    }

    pub(crate) fn from_offsets(
        instance: &Id,
        commit: DecimalU64,
        lineage: &SourceLineage,
        sources: &[SourceInventoryEntry<'_>],
    ) -> Self {
        Self {
            instance_id: instance.clone(),
            run_id: None,
            published_commit: commit,
            lineage: Some(lineage.clone()),
            sources: sources
                .iter()
                .map(|source| PublishedSource {
                    source_id: source.source_id.clone(),
                    table_id: source.table_id.clone(),
                    mode: source.mode,
                    retention: source.retention,
                    epoch: Some(source.epoch),
                    schema_version: Some(source.schema_version),
                    partitions: source
                        .partitions
                        .iter()
                        .map(|partition| PublishedPartition {
                            partition: partition.partition as usize,
                            high_water: Some(partition.high_water),
                            partition_ended: Some(partition.partition_ended),
                        })
                        .collect(),
                })
                .collect(),
            clocks: None,
            rolling_clocks: None,
        }
    }

    pub(crate) fn cut(&self) -> (&Id, DecimalU64) {
        (&self.instance_id, self.published_commit)
    }

    pub(crate) fn check(&self, instance: &Id, minimum: DecimalU64) -> Result<()> {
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

    pub(crate) fn contains_source(&self, id: &Id, definition: &SourceDefinition) -> Result<bool> {
        Ok(self.matching_source(id, definition)?.is_some())
    }

    pub(crate) fn source_position(
        &self,
        id: &Id,
        definition: &SourceDefinition,
        partition: u32,
    ) -> Result<Option<InventoryPosition>> {
        let Some(source) = self.matching_source(id, definition)? else {
            return Ok(None);
        };
        let part = source
            .partitions
            .get(partition as usize)
            .ok_or_else(incompatible)?;
        source.position(part).map(Some)
    }

    pub(crate) fn progress(&self, id: &Id, partition: u32) -> Result<(&Id, InventoryPosition)> {
        let source = self.registered_source(id)?;
        let part = source.partitions.get(partition as usize).ok_or_else(|| {
            Error::new(
                "SOURCE_PARTITION",
                format!("source {} has no partition {partition}", id.as_str()),
            )
        })?;
        Ok((&source.table_id, source.position(part)?))
    }

    pub(crate) fn source_clock(&self, id: &Id) -> Result<(&Id, DecimalU64, SourceClock)> {
        let source = self.registered_source(id)?;
        let epoch = source.epoch.ok_or_else(incompatible)?;
        let clock = self
            .clocks
            .as_ref()
            .and_then(|clocks| {
                clocks
                    .iter()
                    .find(|record| &record.source_id == id)
                    .map(|record| record.clock)
            })
            .ok_or_else(incompatible)?;
        Ok((&source.table_id, epoch, clock))
    }

    pub(crate) fn with_rolling_clocks(
        mut self,
        observe: impl FnMut(&Id) -> Result<Option<RollingClockPosition>>,
    ) -> Result<Self> {
        let ids = self
            .sources
            .iter()
            .filter(|source| source.retention == SourceRetention::KeepRows)
            .map(|source| &source.source_id);
        self.rolling_clocks = Some(PublishedRollingClock::capture(ids, observe)?);
        Ok(self)
    }

    pub(crate) fn source_rolling_clock(
        &self,
        id: &Id,
    ) -> Result<(&Id, DecimalU64, Option<&RollingClockPosition>)> {
        let source = self.registered_source(id)?;
        if source.retention != SourceRetention::KeepRows {
            return Err(Error::new(
                "WINDOW_ONLY_SOURCE",
                "rolling time requires a source that keeps rows",
            ));
        }
        let clock = self
            .rolling_clocks
            .as_ref()
            .and_then(|clocks| clocks.iter().find(|clock| &clock.source_id == id))
            .ok_or_else(incompatible)?;
        Ok((
            &source.table_id,
            source.epoch.ok_or_else(incompatible)?,
            clock.rolling_clock.as_ref(),
        ))
    }

    pub(crate) fn check_rolling_scope(&self, run: Option<&Id>) -> Result<()> {
        self.check_clock_scope(run)?;
        let clocks = self.rolling_clocks.as_ref().ok_or_else(|| {
            Error::new(
                "SOURCE_WAIT_ROLLING_UNAVAILABLE",
                "the published inventory does not include rolling clock evidence",
            )
        })?;
        let mut retained = self
            .sources
            .iter()
            .filter(|source| source.retention == SourceRetention::KeepRows);
        for clock in clocks {
            if retained
                .next()
                .is_none_or(|source| source.source_id != clock.source_id)
                || clock
                    .rolling_clock
                    .as_ref()
                    .is_some_and(|position| !position.valid_at(self.published_commit))
            {
                return Err(incompatible());
            }
        }
        if retained.next().is_some() {
            return Err(incompatible());
        }
        Ok(())
    }

    pub(crate) fn check_clocks(&self, run: &Id) -> Result<()> {
        self.check_clock_scope(Some(run))
    }

    pub(crate) fn check_clock_scope(&self, run: Option<&Id>) -> Result<()> {
        let clocks = self.clocks.as_ref().ok_or_else(|| {
            Error::new(
                "SOURCE_WAIT_CLOCK_UNAVAILABLE",
                "the daemon's published source inventory does not include watermark evidence",
            )
        })?;
        if self.run_id.as_ref() != run
            || (!self.sources.is_empty() && self.published_commit.get() == 0)
            || clocks.len() != self.sources.len()
            || self.sources.iter().zip(clocks).any(|(source, record)| {
                source.source_id != record.source_id
                    || source.epoch.is_none_or(|epoch| epoch.get() == 0)
                    || source
                        .schema_version
                        .is_none_or(|version| version.get() == 0 || version > self.published_commit)
                    || source.partitions.iter().any(|part| {
                        part.partition_ended.is_none()
                            || part
                                .high_water
                                .is_none_or(|offset| offset > self.published_commit)
                    })
                    || record.clock.complete
                        != source
                            .partitions
                            .iter()
                            .all(|part| part.partition_ended == Some(true))
            })
        {
            return Err(incompatible());
        }
        Ok(())
    }

    fn registered_source(&self, id: &Id) -> Result<&PublishedSource> {
        self.sources
            .iter()
            .find(|entry| &entry.source_id == id)
            .ok_or_else(|| {
                Error::new(
                    "UNKNOWN_SOURCE",
                    format!("source {} is not registered", id.as_str()),
                )
            })
    }

    fn matching_source(
        &self,
        id: &Id,
        definition: &SourceDefinition,
    ) -> Result<Option<&PublishedSource>> {
        for registered in &self.sources {
            if &registered.source_id == id {
                if &registered.definition() == definition {
                    return Ok(Some(registered));
                }
                return Err(conflict(id));
            }
            if registered.table_id == definition.table_id {
                return Err(conflict(id));
            }
        }
        Ok(None)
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

    fn effective_tables(
        &self,
    ) -> impl Iterator<Item = Result<(&Id, &TableDefinition, DecimalU64)>> {
        self.operations
            .iter()
            .filter(|record| record.operation == CatalogOperation::CreateTable)
            .map(|record| {
                let id = &record.catalog_id;
                let (definition, version) = self.effective_table(id).ok_or_else(incompatible)?;
                Ok((id, definition, version))
            })
    }

    pub(crate) fn resolve_table(
        &self,
        selector: TableSelector,
    ) -> Result<(Id, &TableDefinition, DecimalU64)> {
        let name = match selector {
            TableSelector::Id(id) => {
                let (definition, version) = self.effective_table(&id).ok_or_else(|| {
                    Error::new(
                        "TABLE_NOT_FOUND",
                        "no table has that ID in the current catalog",
                    )
                })?;
                return Ok((id, definition, version));
            }
            TableSelector::Name(name) => name,
        };
        let mut matched = None;
        for table in self.effective_tables() {
            let (id, definition, version) = table?;
            if definition.name != name {
                continue;
            }
            if matched.is_some() {
                return Err(incompatible());
            }
            matched = Some((id.clone(), definition, version));
        }
        matched.ok_or_else(|| {
            Error::new(
                "TABLE_NAME_NOT_FOUND",
                "no table has that exact name; use list-tables to see available names",
            )
        })
    }

    fn contains_table(&self, input: &TableInput) -> Result<bool> {
        if self.views.iter().any(|view| view.view_id == input.table_id)
            || self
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
        let mut overrides = BTreeSet::new();
        for table in &self.tables {
            if !overrides.insert(&table.table_id)
                || !self.operations.iter().any(|record| {
                    record.catalog_id == table.table_id
                        && record.operation == CatalogOperation::CreateTable
                        && matches!(&record.definition, CatalogDefinition::Table(original)
                            if original.name == table.definition.name)
                })
            {
                return Err(incompatible());
            }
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

pub(crate) async fn read_definitions(
    client: &Client,
    instance: &Id,
    minimum: DecimalU64,
    include_sources: bool,
) -> Result<(Catalog, Option<SourceInventory>)> {
    read_definitions_with_lineage(client, instance, minimum, include_sources, None).await
}

pub(crate) async fn read_definitions_with_lineage(
    client: &Client,
    instance: &Id,
    mut minimum: DecimalU64,
    include_sources: bool,
    lineage: Option<&SourceLineage>,
) -> Result<(Catalog, Option<SourceInventory>)> {
    for _ in 0..4 {
        let catalog: Catalog = client.checked_catalog().await?;
        catalog.check(instance, minimum)?;
        if !include_sources {
            return Ok((catalog, None));
        }
        let inventory: SourceInventory = if let Some(lineage) = lineage {
            // Typed deserialization alone may discard extra fields on unit lineage variants.
            let raw: serde_json::Value = client.checked_get("/api/v1/sources").await?;
            if !crate::watch_view::valid_lineage(&raw["lineage"], lineage) {
                return Err(Error::new(
                    "IMPORT_CUT_CHANGED",
                    "source inventory returned a different or invalid write lineage",
                ));
            }
            serde_json::from_value(raw).map_err(|_| {
                Error::new(
                    "IMPORT_SOURCE_INCONSISTENT",
                    "the daemon returned an invalid source inventory",
                )
            })?
        } else {
            client.checked_get("/api/v1/sources").await?
        };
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

async fn connect(runtime_path: &Path) -> Result<(Client, Status)> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 {
        return Err(Error::new(
            "CATALOG_UNAVAILABLE",
            "catalog setup needs daemon API version 1",
        ));
    }
    Ok((client, status))
}

struct Preparation {
    published_commit: DecimalU64,
    tables: Vec<bool>,
    sources: Vec<bool>,
    views: Vec<bool>,
}

async fn prepare(client: &Client, status: &Status, manifest: &Manifest) -> Result<Preparation> {
    let include_sources = !manifest.sources.is_empty();
    let native_enrollment = include_sources
        && status
            .capabilities
            .iter()
            .any(|item| item == source_enrollment::CAPABILITY);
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
    let (catalog, inventory) = read_definitions(
        client,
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
            let present = inventory
                .as_ref()
                .ok_or_else(incompatible)?
                .contains_source(&source.source_id, &source.definition)?;
            if !native_enrollment && !present {
                source.definition.retention.validate_new_source(
                    catalog
                        .views
                        .iter()
                        .any(|view| view.bound_table_ids.contains(table)),
                )?;
            }
            Ok(present)
        })
        .collect::<Result<Vec<_>>>()?;
    if !native_enrollment
        && inventory.as_ref().is_some_and(|inventory| {
            inventory.sources.len() + sources.iter().filter(|&&present| !present).count()
                > MAX_SOURCES
        })
    {
        return Err(Error::new(
            "SOURCE_LIMIT",
            "manifest sources exceed workspace capacity",
        ));
    }
    if native_enrollment {
        let entries = manifest
            .sources
            .iter()
            .map(|source| SourceEnrollment {
                source_id: source.source_id.clone(),
                definition: source.definition.clone(),
                planned_table: catalog
                    .effective_table(&source.definition.table_id)
                    .is_none(),
            })
            .collect();
        let checked = source_enrollment::check(
            client,
            &status.instance_id,
            catalog.published_commit,
            entries,
        )
        .await?;
        if checked.iter().zip(&sources).any(|(state, present)| {
            (*state == SourceEnrollmentState::AlreadyRegistered) != *present
        }) {
            return Err(incompatible());
        }
    }
    let views = manifest
        .views
        .iter()
        .map(|view| catalog.contains_view(view))
        .collect::<Result<Vec<_>>>()?;
    validate_definitions(&catalog, inventory.as_ref(), manifest, &tables, &views)?;
    Ok(Preparation {
        published_commit: catalog.published_commit,
        tables,
        sources,
        views,
    })
}

#[derive(Serialize)]
pub(crate) struct CheckReport {
    instance_id: Id,
    published_commit: DecimalU64,
    would_apply: usize,
    unchanged: usize,
    write_ready: bool,
}

#[derive(Serialize)]
pub(crate) struct TableSchemaReport {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    table_id: Id,
    schema_version: DecimalU64,
    definition: TableDefinition,
}

async fn checked_table_catalog(runtime_path: &Path) -> Result<(Id, Catalog)> {
    let (client, status) = connect(runtime_path).await?;
    let catalog: Catalog = client.checked_catalog().await?;
    catalog.check(&status.instance_id, status.published_commit)?;
    Ok((client.run_id, catalog))
}

pub(crate) async fn table_schema(
    runtime_path: &Path,
    selector: TableSelector,
) -> Result<TableSchemaReport> {
    let (run_id, catalog) = checked_table_catalog(runtime_path).await?;
    let (table_id, definition, schema_version) = catalog.resolve_table(selector)?;
    if schema_version.get() == 0 || schema_version > catalog.published_commit {
        return Err(incompatible());
    }
    Ok(TableSchemaReport {
        instance_id: catalog.instance_id.clone(),
        run_id,
        published_commit: catalog.published_commit,
        table_id,
        schema_version,
        definition: definition.clone(),
    })
}

#[derive(Serialize)]
pub(crate) struct TableInventory {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    tables: Vec<TableEntry>,
}

#[derive(Serialize)]
struct TableEntry {
    table_id: Id,
    name: Identifier,
    schema_version: DecimalU64,
}

pub(crate) async fn list_tables(runtime_path: &Path) -> Result<TableInventory> {
    let (run_id, catalog) = checked_table_catalog(runtime_path).await?;
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut tables = Vec::new();
    for table in catalog.effective_tables() {
        let (id, definition, schema_version) = table?;
        if schema_version.get() == 0
            || schema_version > catalog.published_commit
            || !names.insert(&definition.name)
            || !ids.insert(id)
        {
            return Err(incompatible());
        }
        tables.push(TableEntry {
            table_id: id.clone(),
            name: definition.name.clone(),
            schema_version,
        });
    }
    tables.sort_by(|left, right| left.table_id.cmp(&right.table_id));
    Ok(TableInventory {
        instance_id: catalog.instance_id,
        run_id,
        published_commit: catalog.published_commit,
        tables,
    })
}

#[derive(Deserialize, Serialize)]
pub(crate) struct MigrationReport {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    commit_id: DecimalU64,
    outcome: String,
    replayed_receipt: bool,
    receipt: SchemaMigrationReceipt,
}

pub(crate) async fn add_column(
    runtime_path: &Path,
    request_path: &Path,
) -> Result<MigrationReport> {
    let request: AddColumnRequest = decode(&input_bytes(request_path, BODY_LIMIT)?)?;
    let (mut client, status) = connect(runtime_path).await?;
    if status.lifecycle != "ready"
        || !status
            .capabilities
            .iter()
            .any(|capability| capability == "additive_schema_migration")
    {
        return Err(Error::new(
            "SCHEMA_MIGRATION_UNAVAILABLE",
            "adding a column needs a write-ready daemon with additive schema migration enabled",
        ));
    }
    client.write_epoch = status.authority_epoch;
    let unknown = || {
        Error::new(
            "SCHEMA_MIGRATION_OUTCOME_UNKNOWN",
            "migration outcome is unknown; reconnect and rerun the exact request file",
        )
    };
    let reply: MigrationReport = client
        .checked_long_post("/api/v1/catalog/migrations", &request)
        .await
        .map_err(|error| {
            if matches!(
                error.code.as_str(),
                "CLIENT_NETWORK" | "CLIENT_PROTOCOL" | "OUTCOME_UNKNOWN"
            ) {
                unknown()
            } else {
                error
            }
        })?;
    if reply.instance_id != status.instance_id
        || reply.published_commit < status.published_commit
        || reply.outcome != "committed"
        || reply.receipt.operation_id != request.operation_id
        || reply.receipt.table_id != request.table_id
        || request.expected_schema_version.get().checked_add(1)
            != Some(reply.receipt.schema_version.get())
        || reply.commit_id != reply.receipt.commit
        || reply.commit_id.get() == 0
        || reply.commit_id > reply.published_commit
        || (!reply.replayed_receipt && reply.commit_id <= status.published_commit)
    {
        return Err(unknown());
    }
    Ok(reply)
}

pub(crate) enum ViewChange {
    Build,
    Replace,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ViewChangeReport {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    commit_id: DecimalU64,
    outcome: String,
    replayed_receipt: bool,
    operation_id: Id,
    view_id: Id,
    generation: DecimalU64,
}

pub(crate) async fn change_view(
    runtime_path: &Path,
    request_path: &Path,
    change: ViewChange,
) -> Result<ViewChangeReport> {
    let bytes = input_bytes(request_path, BODY_LIMIT)?;
    let request = match change {
        ViewChange::Build => ViewLifecycleRequest::Build(decode(&bytes)?),
        ViewChange::Replace => ViewLifecycleRequest::Replace(decode(&bytes)?),
    };
    let (mut client, status) = connect(runtime_path).await?;
    if status.lifecycle != "ready"
        || !status
            .capabilities
            .iter()
            .any(|capability| capability == "view_lifecycle")
    {
        return Err(Error::new(
            "VIEW_CHANGE_UNAVAILABLE",
            "building or replacing a view needs a write-ready daemon with view lifecycle enabled",
        ));
    }
    client.write_epoch = status.authority_epoch;
    let unknown = || {
        Error::new(
            "VIEW_CHANGE_OUTCOME_UNKNOWN",
            "view change outcome is unknown; reconnect and rerun the exact request file",
        )
    };
    let (result, operation, view, expected_commit, generation) = match request {
        ViewLifecycleRequest::Build(body) => {
            let result = client
                .checked_long_post("/api/v1/catalog/view-builds", &body)
                .await;
            (
                result,
                body.operation_id,
                body.view_id,
                body.expected_commit,
                Some(1),
            )
        }
        ViewLifecycleRequest::Replace(body) => {
            let result = client
                .checked_long_post("/api/v1/catalog/view-replacements", &body)
                .await;
            (
                result,
                body.operation_id,
                body.view_id,
                body.expected_commit,
                body.expected_generation.get().checked_add(1),
            )
        }
    };
    let reply: ViewChangeReport = result.map_err(|error| {
        if matches!(
            error.code.as_str(),
            "CLIENT_NETWORK" | "CLIENT_PROTOCOL" | "OUTCOME_UNKNOWN"
        ) {
            unknown()
        } else {
            error
        }
    })?;
    if reply.instance_id != status.instance_id
        || reply.published_commit < status.published_commit
        || reply.outcome != "committed"
        || reply.operation_id != operation
        || reply.view_id != view
        || Some(reply.generation.get()) != generation
        || reply.commit_id.get() == 0
        || reply.commit_id > reply.published_commit
        || expected_commit
            .is_some_and(|commit| commit.get().checked_add(1) != Some(reply.commit_id.get()))
        || (!reply.replayed_receipt && reply.commit_id <= status.published_commit)
    {
        return Err(unknown());
    }
    Ok(reply)
}

pub(crate) async fn check(runtime_path: &Path, manifest: Manifest) -> Result<CheckReport> {
    let (client, status) = connect(runtime_path).await?;
    let prepared = prepare(&client, &status, &manifest).await?;
    let unchanged = prepared
        .tables
        .into_iter()
        .chain(prepared.sources)
        .chain(prepared.views)
        .filter(|&present| present)
        .count();
    Ok(CheckReport {
        instance_id: status.instance_id,
        published_commit: prepared.published_commit,
        would_apply: manifest.tables.len() + manifest.sources.len() + manifest.views.len()
            - unchanged,
        unchanged,
        write_ready: status.lifecycle == "ready",
    })
}

pub(crate) async fn apply(runtime_path: &Path, manifest: Manifest) -> Result<Report> {
    let (mut client, status) = connect(runtime_path).await?;
    if status.lifecycle != "ready" {
        return Err(Error::new(
            "CATALOG_UNAVAILABLE",
            "catalog setup needs a ready daemon",
        ));
    }
    let prepared = prepare(&client, &status, &manifest).await?;
    client.write_epoch = status.authority_epoch;
    let mut report = Report {
        instance_id: status.instance_id,
        published_commit: prepared.published_commit,
        applied: 0,
        unchanged: 0,
    };
    for (table, present) in manifest.tables.iter().zip(prepared.tables) {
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
    for (source, present) in manifest.sources.iter().zip(prepared.sources) {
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
    for (view, present) in manifest.views.iter().zip(prepared.views) {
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
        !manifest.sources.is_empty(),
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
            .contains_source(&source.source_id, &source.definition)?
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

fn validate_definitions(
    catalog: &Catalog,
    inventory: Option<&SourceInventory>,
    manifest: &Manifest,
    tables: &[bool],
    views: &[bool],
) -> Result<()> {
    if tables.iter().chain(views).all(|&present| present) {
        return Ok(());
    }
    let mut bind_catalog = sql::Catalog::default();
    let mut names: BTreeSet<_> = catalog.views.iter().map(|view| &view.name).collect();
    for table in catalog.effective_tables() {
        let (id, definition, _) = table?;
        names.insert(&definition.name);
        register_binding(&mut bind_catalog, id, definition)?;
    }
    let new_tables = manifest
        .tables
        .iter()
        .zip(tables)
        .filter(|(_, present)| !**present);
    let new_views = manifest
        .views
        .iter()
        .zip(views)
        .filter(|(_, present)| !**present);
    for name in new_tables
        .clone()
        .map(|(table, _)| &table.definition.name)
        .chain(new_views.clone().map(|(view, _)| &view.name))
    {
        if !names.insert(name) {
            return Err(Error::new(
                "CATALOG_CONFLICT",
                format!("catalog name {:?} is already in use", name.as_str()),
            ));
        }
    }
    let mut new_table_ids = BTreeSet::new();
    for (table, _) in new_tables {
        register_binding(&mut bind_catalog, &table.table_id, &table.definition)?;
        new_table_ids.insert(table.table_id.as_str());
    }
    let retention = manifest
        .sources
        .iter()
        .map(|source| (&source.definition.table_id, source.definition.retention))
        .chain(
            inventory
                .into_iter()
                .flat_map(|inventory| inventory.sources.iter())
                .map(|source| (&source.table_id, source.retention)),
        )
        .map(|(id, retention)| (id.as_str(), retention))
        .collect::<BTreeMap<_, _>>();
    for (view, _) in new_views {
        ViewDefinition::validate_name(&view.name)?;
        let plan = sql::bind(&view.sql, &bind_catalog).map_err(|mut error| {
            error.message = format!(
                "view {} could not bind. {}",
                view.view_id.as_str(),
                error.message
            );
            error
        })?;
        ViewDefinition::validate_output_column_names(
            plan.output_schema.iter().map(|column| &column.name),
        )?;
        for input in &plan.inputs {
            let table = input.id.as_str();
            if inventory.is_some() || new_table_ids.contains(table) {
                SourceRetention::validate_view_input(retention.get(table).copied(), &plan)?;
            }
        }
    }
    Ok(())
}

fn register_binding(
    catalog: &mut sql::Catalog,
    id: &Id,
    definition: &TableDefinition,
) -> Result<()> {
    let table = sql::CatalogTable {
        id: id.as_str().to_owned(),
        name: definition.name.clone(),
        schema: definition.schema()?,
    };
    if catalog.tables.insert(table.name.clone(), table).is_some() {
        return Err(incompatible());
    }
    Ok(())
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

#[derive(Serialize)]
pub(crate) struct ExportReport {
    instance_id: Id,
    published_commit: DecimalU64,
    tables: usize,
    sources: usize,
    views: usize,
}

pub(crate) async fn export(
    runtime_path: &Path,
    output: &Path,
    consent: bool,
) -> Result<ExportReport> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    let supported = |name| {
        status
            .capabilities
            .iter()
            .any(|capability| capability == name)
    };
    if status.api_major != 1 || (supported("ordered_sources") && !supported("source_inventory")) {
        return Err(Error::new(
            "CATALOG_UNAVAILABLE",
            "catalog export needs the current catalog and any registered sources",
        ));
    }
    if supported("encrypted_storage") && !consent {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "this writes unencrypted catalog definitions and saved SQL; use --confirm-plaintext yes to proceed",
        ));
    }
    let (catalog, inventory) = read_definitions(
        &client,
        &status.instance_id,
        status.published_commit,
        supported("source_inventory"),
    )
    .await?;
    let manifest = export_manifest(&catalog, inventory)?;
    let bytes = serde_json::to_vec(&manifest).map_err(|_| invalid_manifest())?;
    let checked = Manifest::from_bytes(&bytes)?;
    let result = ExportReport {
        instance_id: status.instance_id,
        published_commit: catalog.published_commit,
        tables: checked.tables.len(),
        sources: checked.sources.len(),
        views: checked.views.len(),
    };
    let output_error = |_| {
        Error::new(
            "CATALOG_EXPORT_PATH",
            "could not publish the catalog at a new owner-only path",
        )
    };
    let publication = ResultFile::new(output).map_err(output_error)?;
    let mut data = publication.data_file().map_err(output_error)?;
    data.write_all(&bytes).map_err(output_error)?;
    data.sync_all().map_err(output_error)?;
    publication.publish(&data).map_err(output_error)?;
    Ok(result)
}

fn export_manifest(
    catalog: &Catalog,
    inventory: Option<SourceInventory>,
) -> Result<ManifestFormat> {
    let mut bind_catalog = sql::Catalog::default();
    let mut tables = Vec::new();
    for table in catalog.effective_tables() {
        let (table_id, definition, _) = table?;
        register_binding(&mut bind_catalog, table_id, definition)?;
        tables.push(TableInput {
            table_id: table_id.clone(),
            definition: definition.clone(),
        });
    }

    let sources: Vec<_> = inventory
        .into_iter()
        .flat_map(|inventory| inventory.sources)
        .map(|source| SourceInput {
            definition: source.definition(),
            source_id: source.source_id,
        })
        .collect();
    let owned_tables: BTreeSet<_> = sources
        .iter()
        .map(|source| source.definition.table_id.as_str())
        .collect();
    if sources.iter().any(|source| {
        !tables
            .iter()
            .any(|table| table.table_id == source.definition.table_id)
    }) {
        return Err(incompatible());
    }
    let mut views = Vec::new();
    for view in &catalog.views {
        let plan = sql::bind(&view.sql, &bind_catalog).map_err(|_| {
            Error::new(
                "CATALOG_NOT_PORTABLE",
                format!(
                    "view {} cannot bind against the exported tables",
                    view.view_id.as_str()
                ),
            )
        })?;
        if plan.rolling.is_some() {
            return Err(Error::new(
                "CATALOG_NOT_PORTABLE",
                format!(
                    "view {} requires an initialized source clock",
                    view.view_id.as_str()
                ),
            ));
        }
        if plan.window.is_some()
            && !plan
                .inputs
                .first()
                .is_some_and(|input| owned_tables.contains(input.id.as_str()))
        {
            return Err(incompatible());
        }
        views.push(ViewInput {
            view_id: view.view_id.clone(),
            name: view.name.clone(),
            sql: view.sql.clone(),
        });
    }
    Ok(ManifestFormat::WithSources {
        tables,
        sources,
        views,
    })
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
