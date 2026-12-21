mod csv_comparison;
mod csv_profile;
mod inspect;
mod key_capacity;
mod live;
mod live_cursor;
mod progress;
mod records;
mod series;
mod snapshot_plan;
#[cfg(test)]
mod tests;
mod transactions;

use crate::api::decode;
pub(crate) use csv_comparison::compare_csv_snapshots;
pub(crate) use inspect::run as inspect_import;
pub(crate) use live::{
    PrepareOptions, PrepareSeries, check as check_import, check_csv as check_csv_import,
    prepare as prepare_import, run as run_live,
};
use progress::{Binding, Progress, ProgressFile};
use records::Records;
use rowvane_core::{
    Error, Result,
    durable::{
        DecimalU64, DurableReceipt, Id, SourceDefinition, SourceMode, SourceRetention,
        SourceStatus, StoredColumn, TableDefinition,
    },
    storage::{CommitOutcome, EngineStore, StoreOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
pub(crate) use series::SeriesBoundary;
use sha2::{Digest, Sha256};
pub(crate) use snapshot_plan::{
    csv_snapshot_schema, diagnose_csv_snapshot, draft_csv_schema, prepare_csv_snapshot,
    profile_csv_snapshot, read_csv_snapshot_plan, review_csv_snapshot,
};
use std::{
    fs::{File, OpenOptions},
    io::Read,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};
use transactions::{Transactions, at_record, confirm, stage};

pub(crate) const MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
pub(crate) const MAX_TRANSACTION_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_TRANSACTION_ROWS: usize = 1_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Encoding {
    Ndjson,
    Csv,
    CsvSnapshot,
}

pub(crate) enum ManifestInput<'a> {
    File(&'a Path),
    SnapshotPlan(&'a Path),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format_version: String,
    source_id: Id,
    table_id: Id,
    epoch: DecimalU64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema_version: Option<DecimalU64>,
    partitions: u32,
    partition: u32,
    mode: SourceMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention: Option<SourceRetention>,
    format: Encoding,
    file_sha256: String,
    primary_key_column_id: Id,
    columns: Vec<StoredColumn>,
    transaction_rows: Option<Vec<usize>>,
}

fn manifest_document(manifest: &impl Serialize) -> Result<Value> {
    // The CLI adds one newline to the compact document.
    crate::json_size::wire_size(manifest, MAX_MANIFEST_BYTES as usize - 1)
        .ok_or_else(invalid_manifest)?;
    serde_json::to_value(manifest).map_err(|_| invalid_manifest())
}

pub(crate) fn initial_snapshot_manifest(
    table_id: &Id,
    source_id: &Id,
    definition: &TableDefinition,
    file_sha256: String,
    grouping: Option<(&[u8], usize)>,
) -> Result<Value> {
    let mut manifest = new_snapshot_manifest(table_id, source_id, definition, file_sha256)?;
    if let Some((bytes, max_rows)) = grouping {
        let records = Records::new(bytes, manifest.format, definition.schema()?)?;
        manifest.transaction_rows = live::plan_groups(
            Transactions::new(&manifest, records),
            table_id,
            max_rows,
            crate::transport::BODY_LIMIT,
            0,
        )?
        .transaction_rows;
    }
    manifest_document(&manifest)
}

fn new_snapshot_manifest(
    table_id: &Id,
    source_id: &Id,
    definition: &TableDefinition,
    file_sha256: String,
) -> Result<Manifest> {
    let manifest = Manifest {
        format_version: "1".into(),
        source_id: source_id.clone(),
        table_id: table_id.clone(),
        epoch: DecimalU64::new(1),
        schema_version: None,
        partitions: 1,
        partition: 0,
        mode: SourceMode::Versioned,
        retention: None,
        format: Encoding::CsvSnapshot,
        file_sha256,
        primary_key_column_id: definition.primary_key_column_id.clone(),
        columns: definition.columns.clone(),
        transaction_rows: None,
    };
    validate_manifest(&manifest, "1")?;
    Ok(manifest)
}

pub(crate) fn run(
    data: &Path,
    manifest: &Path,
    input: &Path,
    progress_dir: &Path,
    options: StoreOptions,
) -> Result<Value> {
    let (manifest, bytes) = load_input(manifest, input)?;
    let data = std::path::absolute(data).map_err(|_| storage())?;
    let leaf = data.file_name().ok_or_else(storage)?;
    let parent = data
        .parent()
        .ok_or_else(storage)?
        .canonicalize()
        .map_err(|_| storage())?;
    let data = parent.join(leaf);
    let progress_file = ProgressFile::open(progress_dir, &data)?;
    let mut store = EngineStore::open(&data, options)?;
    import(&mut store, &manifest, &bytes, &progress_file)
}

fn load_input(manifest: &Path, input: &Path) -> Result<(Manifest, Vec<u8>)> {
    let manifest: Manifest =
        decode(&read_file(manifest, MAX_MANIFEST_BYTES)?).map_err(|_| invalid_manifest())?;
    if manifest.format == Encoding::CsvSnapshot {
        return Err(Error::new(
            "IMPORT_UNAVAILABLE",
            "CSV snapshots require ingest-live-file",
        ));
    }
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    validate_input(&manifest, &bytes, "1")?;
    Ok((manifest, bytes))
}

fn invalid_manifest() -> Error {
    Error::new(
        "IMPORT_MANIFEST",
        "manifest does not match the import schema",
    )
}

fn validate_input(manifest: &Manifest, bytes: &[u8], version: &str) -> Result<()> {
    if manifest.file_sha256 != format!("{:x}", Sha256::digest(bytes)) {
        return Err(reconcile_with(
            "input file fingerprint differs from the prepared import. Compare the original file's SHA-256 with file_sha256 in the saved plan or manifest",
        ));
    }
    validate_manifest(manifest, version)
}

fn validate_manifest(manifest: &Manifest, version: &str) -> Result<()> {
    if manifest.format_version != version
        || manifest.epoch.get() != 1
        || !(1..=32).contains(&manifest.partitions)
        || manifest.partition >= manifest.partitions
        || manifest.transaction_rows.as_ref().is_some_and(|sizes| {
            sizes
                .iter()
                .any(|size| !(1..=MAX_TRANSACTION_ROWS).contains(size))
        })
    {
        return Err(Error::new(
            "IMPORT_MANIFEST",
            "unsupported source or transaction bounds",
        ));
    }
    if manifest.format == Encoding::CsvSnapshot
        && (manifest.partitions != 1
            || manifest.mode != SourceMode::Versioned
            || manifest.retention == Some(SourceRetention::WindowOnly))
    {
        return Err(Error::new(
            "IMPORT_MANIFEST",
            "CSV snapshots require one versioned partition that keeps rows",
        ));
    }
    Ok(())
}

fn import(
    store: &mut EngineStore,
    manifest: &Manifest,
    bytes: &[u8],
    progress_file: &ProgressFile,
) -> Result<Value> {
    if store.restore_status().is_some() {
        return Err(reconcile());
    }
    if store.table_schema_version(&manifest.table_id)?
        != manifest.schema_version.unwrap_or(DecimalU64::new(1))
    {
        return Err(Error::new(
            "SCHEMA_VERSION_STALE",
            "import manifest uses another table schema version",
        ));
    }
    let table = store.current_table_definition(&manifest.table_id)?;
    if table.columns != manifest.columns
        || table.primary_key_column_id != manifest.primary_key_column_id
    {
        return Err(reconcile());
    }
    let schema = table.schema()?;
    let records = Records::new(bytes, manifest.format, schema.clone())?;
    let (mut progress, first_run) = load_progress(
        manifest,
        Some(progress_file),
        store.instance_id().clone(),
        store
            .write_authority()
            .map(|authority| authority.epoch.clone()),
    )?;
    let position = match store.source_status(&manifest.source_id, manifest.partition) {
        Ok(position) => Some(position),
        Err(error) if error.code == "UNKNOWN_SOURCE" => None,
        Err(error) => return Err(error),
    };
    progress.verify_engine(position.as_ref(), manifest.epoch)?;
    let mut preflight = Transactions::new(manifest, records);
    let first = preflight
        .next(progress.confirmed.as_ref())?
        .map(|batch| batch.position);
    let pending = progress.pending.as_ref();
    if pending.is_some_and(|saved| Some(saved) != first.as_ref()) {
        return Err(reconcile());
    }
    let rest = (|| -> Result<()> {
        while preflight.next(progress.confirmed.as_ref())?.is_some() {}
        Ok(())
    })();
    if let Err(error) = rest {
        if let Some(saved) = pending
            && let Some(source) = position
                .as_ref()
                .filter(|source| source.high_water == saved.offset)
        {
            // Older imports may have committed this exact batch before encountering a malformed tail.
            let saved = saved.clone();
            let receipt = source.latest_receipt.clone().ok_or_else(reconcile)?;
            confirm(progress_file, &mut progress, saved, receipt)?;
        }
        return Err(error);
    }
    let records = Records::new(bytes, manifest.format, schema)?;
    committed(store.register_source(manifest.source_id.clone(), source_definition(manifest)))?;
    if first_run {
        progress_file.save(&progress)?;
    }
    import_transactions(store, manifest, records, progress_file, &mut progress)?;
    Ok(summary(
        manifest,
        progress,
        DecimalU64::new(store.published_commit()),
    ))
}

fn load_progress(
    manifest: &Manifest,
    progress_file: Option<&ProgressFile>,
    instance_id: Id,
    write_epoch: Option<Id>,
) -> Result<(Progress, bool)> {
    let binding = Binding {
        manifest_sha256: format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(manifest).map_err(|_| storage())?)
        ),
        instance_id,
        write_epoch,
    };
    let saved = progress_file.map(ProgressFile::load).transpose()?.flatten();
    let first_run = saved.is_none();
    let progress = match saved {
        Some(progress) => {
            progress
                .binding
                .verify_workspace(&binding.instance_id, binding.write_epoch.as_ref())?;
            if progress.binding != binding {
                if manifest.retention.is_some() {
                    return Err(progress::different_plan());
                }
                // The first retention-aware importer wrote out the default policy.
                let mut previous = manifest.clone();
                previous.retention = Some(SourceRetention::KeepRows);
                let previous_binding = Binding {
                    manifest_sha256: format!(
                        "{:x}",
                        Sha256::digest(serde_json::to_vec(&previous).map_err(|_| storage())?)
                    ),
                    ..binding
                };
                if progress.binding != previous_binding {
                    return Err(progress::different_plan());
                }
            }
            progress
        }
        None => Progress::new(binding),
    };
    Ok((progress, first_run))
}

fn source_definition(manifest: &Manifest) -> SourceDefinition {
    SourceDefinition {
        table_id: manifest.table_id.clone(),
        mode: manifest.mode,
        retention: manifest.retention.unwrap_or_default(),
        partitions: manifest.partitions,
    }
}

fn summary(manifest: &Manifest, progress: Progress, published_commit: DecimalU64) -> Value {
    json!({
        "source_id":manifest.source_id,
        "partition":manifest.partition,
        "epoch":manifest.epoch,
        "high_water":progress.high_water().to_string(),
        "published_commit":published_commit,
        "latest_receipt":progress.confirmed.map(|confirmed| confirmed.receipt),
    })
}

fn import_transactions(
    store: &mut EngineStore,
    manifest: &Manifest,
    records: Records<'_>,
    progress_file: &ProgressFile,
    progress: &mut Progress,
) -> Result<()> {
    let mut transactions = Transactions::new(manifest, records);
    while let Some(batch) = transactions.next(progress.confirmed.as_ref())? {
        stage(progress_file, progress, &batch.position)?;
        let result = committed(store.submit_source(batch.request))
            .map_err(|error| at_record(error, batch.start_line, batch.start_byte))?;
        let DurableReceipt::Source(receipt) = result else {
            return Err(storage());
        };
        confirm(progress_file, progress, batch.position, receipt)?;
    }
    if progress.pending.is_some() {
        return Err(reconcile());
    }
    Ok(())
}

fn committed(outcome: CommitOutcome) -> Result<DurableReceipt> {
    match outcome {
        CommitOutcome::Committed(receipt) => Ok(receipt),
        CommitOutcome::Rejected(error) => Err(error),
        CommitOutcome::Unknown(_) => Err(Error::new(
            "OUTCOME_UNKNOWN",
            "reopen the engine and retry this import with the same files",
        )),
    }
}

fn read_file(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_import_file(path)?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| storage())?;
    if bytes.len() as u64 > limit {
        return Err(Error::new(
            "IMPORT_LIMIT",
            "input exceeds the file byte limit",
        ));
    }
    Ok(bytes)
}

fn open_import_file(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| storage())?;
    if !file.metadata().map_err(|_| storage())?.is_file() {
        return Err(storage());
    }
    Ok(file)
}

fn reconcile() -> Error {
    reconcile_with("file, schema, engine authority or source position differs")
}

fn reconcile_with(message: &'static str) -> Error {
    Error::new("IMPORT_NEEDS_RECONCILIATION", message)
}

fn storage() -> Error {
    Error::new(
        "IMPORT_STORAGE",
        "cannot read or synchronize local import files",
    )
}
