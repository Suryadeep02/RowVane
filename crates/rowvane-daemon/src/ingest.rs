mod progress;
mod records;
#[cfg(test)]
mod tests;

use crate::api::decode;
use progress::{Binding, Confirmed, Position, Progress, ProgressFile};
use records::Records;
use rowvane_core::{
    Error, Result,
    durable::{
        DecimalU64, DurableReceipt, Id, SourceBatch, SourceDefinition, SourceMode, SourceRetention,
        SourceStatus, StoredColumn,
    },
    storage::{CommitOutcome, EngineStore, StoreOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, io::Read, os::unix::fs::OpenOptionsExt, path::Path};

const MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
const MAX_TRANSACTION_BYTES: usize = 1024 * 1024;
const MAX_TRANSACTION_ROWS: usize = 1_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Encoding {
    Ndjson,
    Csv,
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

pub(crate) fn run(
    data: &Path,
    manifest: &Path,
    input: &Path,
    progress_dir: &Path,
    options: StoreOptions,
) -> Result<Value> {
    let manifest: Manifest = decode(&read_file(manifest, MAX_MANIFEST_BYTES)?).map_err(|_| {
        Error::new(
            "IMPORT_MANIFEST",
            "manifest does not match the import schema",
        )
    })?;
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    if manifest.file_sha256 != format!("{:x}", Sha256::digest(&bytes)) {
        return Err(reconcile());
    }
    if manifest.format_version != "1"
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
    let binding = Binding {
        manifest_sha256: format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(manifest).map_err(|_| storage())?)
        ),
        instance_id: store.instance_id().clone(),
        write_epoch: store
            .write_authority()
            .map(|authority| authority.epoch.clone()),
    };
    let mut records = Records::new(bytes, manifest.format, table.schema()?)?;
    let saved = progress_file.load()?;
    let first_run = saved.is_none();
    let mut progress = match saved {
        Some(progress) => {
            if progress.binding != binding {
                if manifest.retention.is_some() {
                    return Err(reconcile());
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
                    return Err(reconcile());
                }
            }
            progress
        }
        None => Progress::new(binding),
    };
    let position = match store.source_status(&manifest.source_id, manifest.partition) {
        Ok(position) => Some(position),
        Err(error) if error.code == "UNKNOWN_SOURCE" => None,
        Err(error) => return Err(error),
    };
    progress.verify_engine(position.as_ref(), manifest.epoch)?;
    committed(store.register_source(
        manifest.source_id.clone(),
        SourceDefinition {
            table_id: manifest.table_id.clone(),
            mode: manifest.mode,
            retention: manifest.retention.unwrap_or_default(),
            partitions: manifest.partitions,
        },
    ))?;
    if first_run {
        progress_file.save(&progress)?;
    }
    import_transactions(store, manifest, &mut records, progress_file, &mut progress)?;
    Ok(json!({
        "source_id":manifest.source_id,
        "partition":manifest.partition,
        "epoch":manifest.epoch,
        "high_water":progress.high_water().to_string(),
        "published_commit":store.published_commit().to_string(),
        "latest_receipt":progress.confirmed.map(|confirmed| confirmed.receipt),
    }))
}

fn import_transactions(
    store: &mut EngineStore,
    manifest: &Manifest,
    records: &mut Records<'_>,
    progress_file: &ProgressFile,
    progress: &mut Progress,
) -> Result<()> {
    let resume = progress.high_water();
    let mut sizes = manifest
        .transaction_rows
        .as_ref()
        .map(|sizes| sizes.iter().copied());
    let mut offset = 0;
    while let Some(size) = sizes
        .as_mut()
        .map_or_else(|| (!records.done()).then_some(1), Iterator::next)
    {
        offset += 1;
        let start_byte = records.byte;
        let start_line = records.line;
        let mut events = Vec::new();
        for _ in 0..size {
            let line = records.line;
            let byte = records.byte;
            let text = records
                .next()
                .ok_or_else(|| records::invalid(line, byte, "incomplete transaction"))?;
            if records.byte - start_byte > MAX_TRANSACTION_BYTES {
                return Err(records::invalid(
                    line,
                    byte,
                    "transaction exceeds the byte limit",
                ));
            }
            if offset > resume {
                events.push(records.event(text, manifest.mode).map_err(|_| {
                    records::invalid(line, byte, "invalid operation, revision or typed row")
                })?);
            }
        }
        if offset <= resume {
            if offset == resume
                && progress.confirmed.as_ref().is_none_or(|confirmed| {
                    confirmed.position.next_byte != records.byte
                        || confirmed.position.next_line != records.line
                })
            {
                return Err(reconcile());
            }
            continue;
        }
        let request = SourceBatch {
            schema_version: manifest.schema_version,
            source_id: manifest.source_id.clone(),
            epoch: manifest.epoch,
            partition: manifest.partition,
            offset: DecimalU64::new(offset),
            events,
        };
        let pending = Position {
            offset: request.offset,
            next_byte: records.byte,
            next_line: records.line,
            request_sha256: request.fingerprint()?,
        };
        if let Some(existing) = &progress.pending {
            if *existing != pending {
                return Err(reconcile());
            }
        } else {
            progress.pending = Some(pending.clone());
            progress_file.save(progress)?;
        }
        let result = committed(store.submit_source(request)).map_err(|error| {
            Error::new(
                &error.code,
                format!("line {start_line}, byte {start_byte}: {}", error.message),
            )
        })?;
        let DurableReceipt::Source(receipt) = result else {
            return Err(storage());
        };
        progress.pending = None;
        progress.confirmed = Some(Confirmed {
            position: pending,
            receipt,
        });
        progress_file.save(progress)?;
    }
    if offset < resume || progress.pending.is_some() {
        return Err(reconcile());
    }
    if !records.done() {
        return Err(records::invalid(
            records.line,
            records.byte,
            "record outside declared transactions",
        ));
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
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| storage())?;
    if !file.metadata().map_err(|_| storage())?.is_file() {
        return Err(storage());
    }
    let mut bytes = Vec::new();
    file.take(limit + 1)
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

fn reconcile() -> Error {
    Error::new(
        "IMPORT_NEEDS_RECONCILIATION",
        "file, schema, engine authority or source position differs",
    )
}

fn storage() -> Error {
    Error::new(
        "IMPORT_STORAGE",
        "cannot read or synchronize local import files",
    )
}
