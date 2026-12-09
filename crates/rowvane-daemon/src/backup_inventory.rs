use crate::{
    catalog_apply::{SourceInventory, SourceLineage},
    gateway::inspect_workspace_backup,
    json_size,
    source_handoff::{BackupSourceProgress, Requirements, check_backup_inventory},
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{DecimalU64, Id, SourceInventoryEntry},
    storage::{BackupLimits, ColdSource, StoreOptions, inspect_backup_with_options},
};
use serde::Serialize;
use serde_json::Value;
use std::path::Path;

const MAX_REPORTS: usize = 256;
const MAX_DOCUMENT_BYTES: usize = 1_048_576;

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Engine,
    Workspace,
}

#[derive(Serialize)]
struct Report<'a> {
    view_id: &'a Id,
    name: &'a Identifier,
    generation: DecimalU64,
}

#[derive(Serialize)]
struct Inventory<'a> {
    format_version: &'static str,
    kind: Kind,
    instance_id: &'a Id,
    commit: DecimalU64,
    lineage: SourceLineage,
    engine_index_sha256: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace_manifest_sha256: Option<String>,
    reports: Vec<Report<'a>>,
    sources: Vec<SourceInventoryEntry<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_progress: Option<BackupSourceProgress>,
}

pub(crate) fn engine(
    package: &Path,
    recovery: &StoreOptions,
    limits: BackupLimits,
    requirements: Option<&Requirements>,
) -> Result<Value> {
    let working_bytes = limits.max_staged_bytes;
    inspect_backup_with_options(package, recovery, limits, |source, report| {
        render(
            source,
            &report.index_sha256,
            None,
            working_bytes,
            requirements,
        )
    })
}

pub(crate) fn workspace(
    package: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    requirements: Option<&Requirements>,
) -> Result<Value> {
    inspect_workspace_backup(package, recovery, limits, |source, report| {
        render(
            source,
            report.engine_index_sha256(),
            Some(report.fingerprint()?),
            limits.max_staged_bytes,
            requirements,
        )
    })
}

fn render(
    source: &ColdSource,
    engine_index_sha256: &str,
    workspace_manifest_sha256: Option<String>,
    working_bytes: u64,
    requirements: Option<&Requirements>,
) -> Result<Value> {
    if requirements.is_some_and(Requirements::includes_rolling_clocks) && source.uses_disk_state() {
        return Err(crate::source_handoff::rolling_unavailable());
    }
    let reports: Vec<_> = source
        .catalog_reports()
        .take(MAX_REPORTS + 1)
        .map(|(view_id, name, generation)| Report {
            view_id,
            name,
            generation: DecimalU64::new(generation),
        })
        .collect();
    if reports.len() > MAX_REPORTS {
        return Err(resource());
    }
    let instance_id = source.instance_id();
    let commit = DecimalU64::new(source.report().commit);
    let lineage = SourceLineage::from_storage(source.restore_status(), source.write_authority());
    let sources = source.source_inventory()?;
    let source_progress = requirements
        .map(|requirements| {
            let inventory = SourceInventory::from_offsets(instance_id, commit, &lineage, &sources);
            let inventory = if requirements.includes_clocks() {
                inventory.with_clocks(|source_id| source.source_clock(source_id))?
            } else {
                inventory
            };
            let inventory = if requirements.includes_rolling_clocks() {
                inventory.with_rolling_clocks(|id| source.source_rolling_clock(id))?
            } else {
                inventory
            };
            check_backup_inventory(requirements, &inventory)
        })
        .transpose()?;
    let inventory = Inventory {
        format_version: "1",
        kind: if workspace_manifest_sha256.is_some() {
            Kind::Workspace
        } else {
            Kind::Engine
        },
        instance_id,
        commit,
        lineage,
        engine_index_sha256,
        workspace_manifest_sha256,
        reports,
        sources,
        source_progress,
    };
    let output_bytes = working_bytes.min(MAX_DOCUMENT_BYTES as u64) as usize;
    if json_size::wire_size(&inventory, output_bytes.saturating_sub(1)).is_none() {
        return Err(resource());
    }
    serde_json::to_value(inventory).map_err(|_| resource())
}

fn resource() -> Error {
    Error::new(
        "BACKUP_INVENTORY_LIMIT",
        "the verified backup inventory exceeds the report or output limit",
    )
}
