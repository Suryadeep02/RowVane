use super::{
    Encoding, MAX_FILE_BYTES, MAX_MANIFEST_BYTES, MAX_TRANSACTION_BYTES, Manifest, ManifestInput,
    invalid_manifest,
    key_capacity::RemainingKeys,
    live_cursor::{Cursor, Opening},
    progress::{Progress, ProgressFile, SavedProgress, SourcePosition},
    read_csv_snapshot_plan, read_file, reconcile,
    records::Records,
    series::{self, Segment, SegmentState, SeriesBoundary},
    source_definition, summary,
    transactions::{Batch, Transactions, at_record, confirm_position, stage_pending},
    validate_input, validate_manifest,
};
use crate::{
    api::{ReadCut, decode, source_enrollment, source_key},
    catalog_apply::{
        Catalog, SourceLineage, TableSelector, read_definitions, read_definitions_with_lineage,
    },
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    gateway::GatewayDirectory,
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Identifier, Result,
    database::MAX_MUTATION_BATCH_BYTES,
    durable::{
        DecimalU64, Id, SourceDefinition, SourceEnrollment, SourceEnrollmentState, SourceMode,
        SourceReceipt, SourceRetention,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Write},
    path::Path,
};

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    authority_epoch: Option<Id>,
    #[serde(default, deserialize_with = "crate::live_workspace::present_lineage")]
    write_lineage: Option<Value>,
    lifecycle: String,
    capabilities: Vec<String>,
    limits: Limits,
}

impl Status {
    fn capacity_lineage(&self) -> Result<SourceLineage> {
        let lineage = self.write_lineage.as_ref().and_then(|raw| {
            SourceLineage::deserialize(raw)
                .ok()
                .filter(|parsed| crate::watch_view::valid_lineage(raw, parsed))
        });
        match (lineage, &self.authority_epoch) {
            (Some(lineage @ SourceLineage::Original), None) => Ok(lineage),
            (
                Some(
                    ref lineage @ SourceLineage::Released {
                        ref authority_epoch,
                    },
                ),
                Some(current),
            ) if authority_epoch == current => Ok(lineage.clone()),
            _ => Err(Error::new(
                "IMPORT_KEY_CAPACITY_UNAVAILABLE",
                "the daemon did not establish a valid write lineage and authority",
            )),
        }
    }
}

#[derive(Deserialize)]
struct Limits {
    request_bytes: usize,
    max_batch_ops: DecimalU64,
}

#[derive(Deserialize)]
struct Source {
    instance_id: Id,
    published_commit: DecimalU64,
    epoch: DecimalU64,
    partition: u32,
    high_water: DecimalU64,
    schema_version: Option<DecimalU64>,
    latest_request_sha256: Option<String>,
    latest_receipt: Option<SourceReceipt>,
    partition_ended: bool,
}

impl Source {
    fn position(&self) -> SourcePosition<'_> {
        SourcePosition {
            epoch: self.epoch,
            high_water: self.high_water,
            latest_request_sha256: self.latest_request_sha256.as_deref(),
            latest_receipt: self.latest_receipt.as_ref(),
        }
    }
}

#[derive(Deserialize)]
struct Reply {
    instance_id: Id,
    published_commit: DecimalU64,
    source_id: Id,
    partition: Option<u32>,
    commit_id: DecimalU64,
    outcome: String,
    replayed_receipt: bool,
    receipt: Option<SourceReceipt>,
}

impl Reply {
    fn check(&self, manifest: &Manifest, instance: &Id, minimum: DecimalU64) -> Result<()> {
        if &self.instance_id != instance
            || self.source_id != manifest.source_id
            || self.outcome != "committed"
            || self.published_commit < minimum
            || self.commit_id.get() == 0
            || self.published_commit < self.commit_id
            || (!self.replayed_receipt && self.commit_id <= minimum)
        {
            return Err(reconcile());
        }
        Ok(())
    }
}

pub(crate) enum PrepareSeries {
    Explicit(SeriesBoundary),
    Next,
}

pub(crate) struct PrepareOptions {
    pub(crate) table: TableSelector,
    pub(crate) source_id: Id,
    pub(crate) format: Encoding,
    pub(crate) mode: SourceMode,
    pub(crate) batch_rows: Option<usize>,
    pub(crate) series: Option<PrepareSeries>,
}

pub(crate) async fn prepare(
    runtime_path: &Path,
    input: &Path,
    options: PrepareOptions,
) -> Result<Value> {
    let PrepareOptions {
        table,
        source_id,
        format,
        mode,
        batch_rows,
        series,
    } = options;
    if let Some(choice) = &series {
        let boundary = match choice {
            PrepareSeries::Explicit(bounds) => Some((bounds.segment, bounds.previous_offset)),
            PrepareSeries::Next => None,
        };
        check_snapshot_start(format, boundary)?;
    }
    if let Some(PrepareSeries::Explicit(bounds)) = &series
        && (bounds.segment.get() == 0
            || (bounds.segment.get() == 1 && bounds.previous_offset.get() != 0))
    {
        return Err(Error::new(
            "IMPORT_MANIFEST",
            "segment numbers start at 1, and segment 1 requires previous offset 0",
        ));
    }
    let format_version = if series.is_some() { "2" } else { "1" };
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1
        || !status
            .capabilities
            .iter()
            .any(|capability| capability == "ordered_sources")
    {
        return Err(Error::new(
            "IMPORT_UNAVAILABLE",
            "import preparation needs a daemon with source support",
        ));
    }
    if matches!(series, Some(PrepareSeries::Next)) && status.lifecycle != "ready" {
        return Err(Error::new(
            "IMPORT_UNAVAILABLE",
            "preparing the next segment needs a ready daemon",
        ));
    }
    let enrollment_check = !matches!(series, Some(PrepareSeries::Next))
        && status
            .capabilities
            .iter()
            .any(|item| item == source_enrollment::CAPABILITY);
    let (catalog, inventory) = read_definitions(
        &client,
        &status.instance_id,
        status.published_commit,
        enrollment_check,
    )
    .await?;
    let (table_id, definition, version) = catalog.resolve_table(table)?;
    if version.get() == 0 || version > catalog.published_commit {
        return Err(reconcile());
    }
    let schema = definition.schema()?;
    let retention = inventory
        .as_ref()
        .and_then(|inventory| inventory.retention_of(&source_id))
        .filter(|retention| *retention != SourceRetention::KeepRows);
    if enrollment_check {
        check_enrollment(
            &client,
            &status,
            &catalog,
            &source_id,
            SourceDefinition {
                table_id: table_id.clone(),
                partitions: 1,
                mode,
                retention: retention.unwrap_or_default(),
            },
        )
        .await?;
    }
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    let mut manifest = Manifest {
        format_version: format_version.into(),
        source_id,
        table_id,
        epoch: DecimalU64::new(1),
        schema_version: (version.get() > 1).then_some(version),
        partitions: 1,
        partition: 0,
        mode,
        retention,
        format,
        file_sha256: format!("{:x}", Sha256::digest(&bytes)),
        primary_key_column_id: definition.primary_key_column_id.clone(),
        columns: definition.columns.clone(),
        transaction_rows: None,
    };
    validate_manifest(&manifest, format_version)?;
    let series = match series {
        Some(PrepareSeries::Explicit(boundary)) => Some(boundary),
        Some(PrepareSeries::Next) => Some(
            next_series_boundary(
                &runtime,
                &client,
                &manifest,
                &status,
                catalog.published_commit,
            )
            .await?,
        ),
        None => None,
    };
    let previous_offset = series
        .as_ref()
        .map_or(0, |bounds| bounds.previous_offset.get());
    let mut transactions =
        Transactions::new(&manifest, Records::new(&bytes, format, schema)?).check_snapshot_keys();
    let row_limit = batch_rows
        .unwrap_or(1)
        .min(usize::try_from(status.limits.max_batch_ops.get()).unwrap_or(usize::MAX));
    if row_limit > 1 {
        manifest.transaction_rows = plan_groups(
            transactions,
            &manifest.table_id,
            row_limit,
            status.limits.request_bytes.min(BODY_LIMIT),
            previous_offset,
        )?
        .transaction_rows;
    } else {
        while let Some(mut batch) = transactions.next(None)? {
            batch.request.offset = absolute_offset(previous_offset, batch.request.offset.get())?;
            check_request_bounds(
                &batch,
                status.limits.request_bytes,
                status.limits.max_batch_ops.get(),
            )?;
        }
    }
    #[derive(Serialize)]
    struct PreparedManifest<'a> {
        #[serde(flatten)]
        manifest: &'a Manifest,
        #[serde(flatten)]
        series: Option<SeriesBoundary>,
    }
    let document = PreparedManifest {
        manifest: &manifest,
        series,
    };
    super::manifest_document(&document)
}

async fn check_enrollment(
    client: &Client,
    status: &Status,
    catalog: &Catalog,
    source_id: &Id,
    definition: SourceDefinition,
) -> Result<SourceEnrollmentState> {
    let states = source_enrollment::check(
        client,
        &status.instance_id,
        catalog.published_commit,
        vec![SourceEnrollment {
            source_id: source_id.clone(),
            definition,
            planned_table: false,
        }],
    )
    .await?;
    states.first().copied().ok_or_else(reconcile)
}

async fn next_series_boundary(
    runtime: &GatewayDirectory,
    client: &Client,
    manifest: &Manifest,
    status: &Status,
    minimum: DecimalU64,
) -> Result<SeriesBoundary> {
    let file = ProgressFile::for_inspection(runtime, &manifest.source_id, manifest.partition)?;
    let SavedProgress::Series(saved) = file.read_saved()? else {
        return Err(Error::new(
            "IMPORT_SERIES_REQUIRED",
            "automatic preparation requires a completed version 2 import segment",
        ));
    };
    if saved.cursor.binding
        != series::binding(
            manifest,
            status.instance_id.clone(),
            status.authority_epoch.clone(),
        )?
    {
        return Err(reconcile());
    }
    let boundary = saved.next_prepared_boundary()?;
    let route = format!(
        "/api/v1/sources/{}/partitions/{}",
        manifest.source_id.as_str(),
        manifest.partition
    );
    let remote = source(client, &route, manifest, &status.instance_id, minimum)
        .await?
        .ok_or_else(reconcile)?;
    if remote.partition_ended {
        return Err(Error::new(
            "IMPORT_PARTITION_ENDED",
            "the source partition has ended",
        ));
    }
    if remote.latest_receipt.as_ref().is_some_and(|receipt| {
        receipt.commit.get() == 0 || receipt.commit > remote.published_commit
    }) {
        return Err(reconcile());
    }
    saved
        .cursor
        .verify_position(Some(remote.position()), manifest.epoch)?;
    file.verify()?;
    Ok(boundary)
}

pub(crate) async fn run(
    runtime_path: &Path,
    manifest: ManifestInput<'_>,
    input: &Path,
) -> Result<Value> {
    run_import(runtime_path, manifest, input, ImportMode::Apply).await
}

pub(crate) async fn check(
    runtime_path: &Path,
    manifest: ManifestInput<'_>,
    input: &Path,
    include_key_capacity: bool,
) -> Result<Value> {
    let mode = if include_key_capacity {
        ImportMode::CheckCapacity
    } else {
        ImportMode::Check
    };
    run_import(runtime_path, manifest, input, mode).await
}

pub(crate) async fn check_csv(runtime_path: &Path, plan: &Path, input: &Path) -> Result<Value> {
    run_import(
        runtime_path,
        ManifestInput::SnapshotPlan(plan),
        input,
        ImportMode::ReviewCsv,
    )
    .await
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ImportMode {
    Apply,
    Check,
    CheckCapacity,
    ReviewCsv,
}

async fn run_import(
    runtime_path: &Path,
    manifest: ManifestInput<'_>,
    input: &Path,
    mode: ImportMode,
) -> Result<Value> {
    let check_only = mode != ImportMode::Apply;
    let include_capacity = mode == ImportMode::CheckCapacity;
    let LiveInput {
        manifest,
        bytes,
        segment,
        snapshot,
    } = load_live_input(manifest, input)?;
    let base = segment
        .as_ref()
        .map_or(0, |segment| segment.previous_offset.get());
    let runtime = open_private_directory(runtime_path)?;
    let mut client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1
        || status.lifecycle != "ready"
        || !status
            .capabilities
            .iter()
            .any(|capability| capability == "ordered_sources")
    {
        return Err(Error::new(
            "IMPORT_UNAVAILABLE",
            "live import needs a ready daemon with source support",
        ));
    }
    if check_only
        && !status
            .capabilities
            .iter()
            .any(|capability| capability == "source_inventory")
    {
        return Err(Error::new(
            "IMPORT_UNAVAILABLE",
            "checking an import needs source inventory support",
        ));
    }
    if include_capacity {
        if manifest.mode != SourceMode::Versioned {
            return Err(Error::new(
                "IMPORT_KEY_CAPACITY_UNAVAILABLE",
                "retained key capacity is only available for versioned imports",
            ));
        }
        if !status
            .capabilities
            .iter()
            .any(|item| item == source_key::CAPACITY_CAPABILITY)
            || !status
                .capabilities
                .iter()
                .any(|item| item == source_enrollment::CAPABILITY)
        {
            return Err(Error::new(
                "IMPORT_KEY_CAPACITY_UNAVAILABLE",
                "the daemon does not support checked key capacity projections",
            ));
        }
    }
    let lineage = if include_capacity {
        Some(status.capacity_lineage()?)
    } else {
        None
    };
    let (catalog, inventory) = read_definitions_with_lineage(
        &client,
        &status.instance_id,
        status.published_commit,
        check_only,
        lineage.as_ref(),
    )
    .await?;
    let inventoried = inventory
        .as_ref()
        .map(|inventory| {
            inventory.source_position(
                &manifest.source_id,
                &source_definition(&manifest),
                manifest.partition,
            )
        })
        .transpose()?
        .flatten();
    let (table, schema_version) = catalog
        .effective_table(&manifest.table_id)
        .ok_or_else(reconcile)?;
    if snapshot
        .as_ref()
        .is_some_and(|plan| plan.table_name != table.name)
    {
        return Err(Error::new(
            "SNAPSHOT_PLAN_INPUT",
            "the prepared snapshot table name differs from the destination",
        ));
    }
    if schema_version != manifest.schema_version.unwrap_or(DecimalU64::new(1)) {
        return Err(Error::new(
            "SCHEMA_VERSION_STALE",
            "import manifest uses another table schema version",
        ));
    }
    if table.columns != manifest.columns
        || table.primary_key_column_id != manifest.primary_key_column_id
    {
        return Err(reconcile());
    }
    let schema = table.schema()?;
    if status
        .capabilities
        .iter()
        .any(|item| item == source_enrollment::CAPABILITY)
    {
        let checked = check_enrollment(
            &client,
            &status,
            &catalog,
            &manifest.source_id,
            source_definition(&manifest),
        )
        .await?;
        if check_only
            && (checked == SourceEnrollmentState::AlreadyRegistered) != inventoried.is_some()
        {
            return Err(reconcile());
        }
    }
    let progress_file = if check_only {
        ProgressFile::for_check(&runtime, &manifest.source_id, manifest.partition)?
    } else {
        client.write_epoch = status.authority_epoch.clone();
        Some(ProgressFile::in_runtime(
            &runtime,
            &manifest.source_id,
            manifest.partition,
        )?)
    };
    let (mut cursor, opening) = Cursor::open(
        &manifest,
        segment.as_ref(),
        progress_file.as_ref(),
        status.instance_id.clone(),
        status.authority_epoch.clone(),
    )?;
    let source_route = format!(
        "/api/v1/sources/{}/partitions/{}",
        manifest.source_id.as_str(),
        manifest.partition
    );
    let existing = if check_only && inventoried.is_none() {
        None
    } else {
        source(
            &client,
            &source_route,
            &manifest,
            &status.instance_id,
            catalog.published_commit,
        )
        .await?
    };
    if let Some(inventoried) = inventoried {
        let source = existing
            .as_ref()
            .filter(|source| source.published_commit == catalog.published_commit)
            .ok_or_else(|| {
                Error::new(
                    "IMPORT_CUT_CHANGED",
                    "the source moved during validation; rerun the check",
                )
            })?;
        if source.epoch != inventoried.epoch
            || source.schema_version.unwrap_or(DecimalU64::new(1)) != inventoried.schema_version
            || source.high_water != inventoried.high_water
            || source.partition_ended != inventoried.partition_ended
        {
            return Err(Error::new(
                "IMPORT_SOURCE_INCONSISTENT",
                "the source inventory and partition disagree",
            ));
        }
    }
    if matches!(opening, Opening::Series { fresh: true, .. }) && existing.is_some()
        || cursor.has_completed_segment() && existing.is_none()
    {
        return Err(reconcile());
    }
    cursor
        .progress()
        .verify_position(existing.as_ref().map(Source::position), manifest.epoch)?;
    let completed = matches!(
        opening,
        Opening::Series {
            state: SegmentState::Complete,
            ..
        }
    );
    if !check_only && completed {
        let published = existing.ok_or_else(reconcile)?.published_commit;
        return Ok(report(
            &manifest,
            segment.as_ref(),
            cursor.into_progress(),
            published,
        ));
    }
    let recovered = existing
        .as_ref()
        .filter(|source| source.high_water.get() > cursor.progress().high_water());
    let mut checked = if completed {
        ImportCheck::new(cursor.progress().high_water(), include_capacity)
    } else {
        let preflight = Transactions::after(
            &manifest,
            Records::new(&bytes, manifest.format, schema.clone())?,
            base,
        )
        .check_snapshot_keys();
        preflight_requests(
            preflight,
            &status.limits,
            cursor.progress(),
            recovered,
            include_capacity.then_some(schema.primary_key()),
        )?
    };
    if snapshot
        .as_ref()
        .is_some_and(|plan| plan.final_offset != checked.planned_offset)
    {
        return Err(Error::new(
            "SNAPSHOT_PLAN_INPUT",
            "the prepared snapshot row count differs from the input",
        ));
    }
    if check_only {
        let key_capacity = if let Some(keys) = checked.keys.take() {
            let cut = ReadCut {
                instance_id: status.instance_id.clone(),
                run_id: client.run_id.clone(),
                published_commit: catalog.published_commit,
            };
            let projection = keys
                .project(
                    &client,
                    &manifest,
                    &cut,
                    existing.is_some(),
                    status.limits.request_bytes,
                )
                .await?;
            let final_status: Status = client.checked_get("/api/v1/status").await?;
            if final_status.instance_id != cut.instance_id
                || final_status.published_commit != cut.published_commit
                || final_status.authority_epoch != status.authority_epoch
                || final_status.lifecycle != "ready"
                || final_status.capacity_lineage().ok().as_ref() != lineage.as_ref()
                || !same_live_session(runtime_path, &runtime, &client)?
            {
                return Err(Error::new(
                    "IMPORT_CUT_CHANGED",
                    "the source or session moved during capacity validation",
                ));
            }
            Some(projection)
        } else {
            None
        };
        if let Some(progress_file) = &progress_file {
            progress_file.verify()?;
        } else if ProgressFile::for_check(&runtime, &manifest.source_id, manifest.partition)?
            .is_some()
        {
            return Err(Error::new(
                "IMPORT_CUT_CHANGED",
                "import progress appeared during validation; rerun the check",
            ));
        }
        runtime.verify().map_err(|_| reconcile())?;
        let mut report = checked.report(
            &manifest,
            segment.as_ref(),
            cursor.progress(),
            existing.as_ref(),
            catalog.published_commit,
        )?;
        report["instance_id"] = json!(status.instance_id);
        report["run_id"] = json!(client.run_id);
        if let Some(capacity) = key_capacity {
            report["key_capacity"] = json!(capacity);
        }
        if mode == ImportMode::ReviewCsv {
            let plan = snapshot.ok_or_else(reconcile)?;
            let retained = existing
                .as_ref()
                .and_then(|source| source.latest_receipt.as_ref())
                .map(|receipt| json!({"offset":receipt.offset, "commit":receipt.commit}));
            return Ok(json!({
                "kind":"rowvane-csv-import-check-v1",
                "table_id":manifest.table_id, "file_sha256":manifest.file_sha256,
                "plan_sha256":plan.plan_sha256, "progress":report, "retained_receipt":retained,
            }));
        }
        return Ok(report);
    }
    let progress_file = progress_file.ok_or_else(reconcile)?;
    if matches!(
        opening,
        Opening::Series {
            state: SegmentState::New,
            ..
        }
    ) {
        cursor.save(&progress_file)?;
    }
    let before = existing
        .as_ref()
        .map_or(catalog.published_commit, |source| source.published_commit);
    let registration: Reply = client
        .checked_post(
            "/api/v1/sources",
            &json!({
                "source_id": manifest.source_id, "definition": source_definition(&manifest),
            }),
        )
        .await
        .map_err(delivery_error)?;
    registration.check(&manifest, &status.instance_id, before)?;
    if matches!(opening, Opening::File { new: true }) {
        cursor.save(&progress_file)?;
    }
    let mut published = registration.published_commit;
    let mut transactions = Transactions::after(
        &manifest,
        Records::new(&bytes, manifest.format, schema)?,
        base,
    );
    while let Some(batch) = transactions.next(cursor.progress().confirmed.as_ref())? {
        if stage_pending(cursor.progress_mut(), &batch.position)? {
            cursor.save(&progress_file)?;
        }
        if let Some(source) = recovered.filter(|source| source.high_water == batch.request.offset) {
            // The retained source status already matches the staged request digest.
            // Confirm the receipt directly, including writes too large to resend over HTTP.
            let receipt = source.latest_receipt.clone().ok_or_else(reconcile)?;
            confirm_position(cursor.progress_mut(), batch.position, receipt)?;
            cursor.save(&progress_file)?;
            continue;
        }
        let reply: Reply = client
            .checked_post("/api/v1/source-batches", &batch.request)
            .await
            .map_err(|error| {
                at_record(delivery_error(error), batch.start_line, batch.start_byte)
            })?;
        reply.check(&manifest, &status.instance_id, published)?;
        let receipt = reply.receipt.ok_or_else(reconcile)?;
        if reply.partition != Some(manifest.partition) || receipt.commit != reply.commit_id {
            return Err(reconcile());
        }
        verify_receipt(&receipt, &batch, cursor.progress(), reply.published_commit)?;
        confirm_position(cursor.progress_mut(), batch.position, receipt)?;
        cursor.save(&progress_file)?;
        published = reply.published_commit;
    }
    if cursor.progress().pending.is_some() {
        return Err(reconcile());
    }
    let final_source = source(
        &client,
        &source_route,
        &manifest,
        &status.instance_id,
        published,
    )
    .await?
    .ok_or_else(reconcile)?;
    cursor
        .progress()
        .verify_position(Some(final_source.position()), manifest.epoch)?;
    let progress = cursor.finish(&progress_file)?;
    Ok(report(
        &manifest,
        segment.as_ref(),
        progress,
        final_source.published_commit,
    ))
}

struct LiveInput {
    manifest: Manifest,
    bytes: Vec<u8>,
    segment: Option<Segment>,
    snapshot: Option<SnapshotTarget>,
}

struct SnapshotTarget {
    table_name: Identifier,
    final_offset: u64,
    plan_sha256: String,
}

fn load_live_input(manifest: ManifestInput<'_>, input: &Path) -> Result<LiveInput> {
    let (manifest, bounds, snapshot) = match manifest {
        ManifestInput::File(path) => {
            let (manifest, bounds) = read_live_manifest(path)?;
            (manifest, bounds, None)
        }
        ManifestInput::SnapshotPlan(path) => {
            let plan = read_csv_snapshot_plan(path)?;
            let final_offset = plan
                .import
                .transaction_rows
                .as_ref()
                .map_or(plan.total_rows.get(), |groups| groups.len() as u64);
            let target = SnapshotTarget {
                table_name: plan.table_name,
                final_offset,
                plan_sha256: plan.plan_sha256,
            };
            (plan.import, None, Some(target))
        }
    };
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    validate_input(&manifest, &bytes, if bounds.is_some() { "2" } else { "1" })?;
    let segment = bounds
        .map(|(number, previous_offset)| -> Result<Segment> {
            let spec = serde_json::to_vec(&manifest).map_err(|_| invalid_manifest())?;
            Ok(Segment {
                number,
                previous_offset,
                manifest_sha256: format!("{:x}", Sha256::digest(spec)),
            })
        })
        .transpose()?;
    Ok(LiveInput {
        manifest,
        bytes,
        segment,
        snapshot,
    })
}

fn read_live_manifest(
    manifest_path: &Path,
) -> Result<(Manifest, Option<(DecimalU64, DecimalU64)>)> {
    let mut document: Value =
        decode(&read_file(manifest_path, MAX_MANIFEST_BYTES)?).map_err(|_| invalid_manifest())?;
    let bounds = if document["format_version"] == "2" {
        let fields = document.as_object_mut().ok_or_else(invalid_manifest)?;
        let number: DecimalU64 =
            serde_json::from_value(fields.remove("segment").ok_or_else(invalid_manifest)?)
                .map_err(|_| invalid_manifest())?;
        let previous_offset = serde_json::from_value(
            fields
                .remove("previous_offset")
                .ok_or_else(invalid_manifest)?,
        )
        .map_err(|_| invalid_manifest())?;
        if number.get() == 0 {
            return Err(invalid_manifest());
        }
        Some((number, previous_offset))
    } else {
        None
    };
    let manifest: Manifest = serde_json::from_value(document).map_err(|_| invalid_manifest())?;
    if bounds.is_some() && (manifest.partitions != 1 || manifest.partition != 0) {
        return Err(Error::new(
            "IMPORT_MANIFEST",
            "file series use one source partition at index zero",
        ));
    }
    if bounds.is_some() {
        check_snapshot_start(manifest.format, bounds)?;
    }
    Ok((manifest, bounds))
}

fn check_snapshot_start(
    format: Encoding,
    boundary: Option<(DecimalU64, DecimalU64)>,
) -> Result<()> {
    if format == Encoding::CsvSnapshot
        && !boundary.is_some_and(|(segment, previous)| segment.get() == 1 && previous.get() == 0)
    {
        return Err(Error::new(
            "IMPORT_MANIFEST",
            "CSV snapshots can only start a file series at segment 1 with previous offset 0",
        ));
    }
    Ok(())
}

fn report(
    manifest: &Manifest,
    segment: Option<&Segment>,
    progress: Progress,
    published: DecimalU64,
) -> Value {
    let mut result = summary(manifest, progress, published);
    if let Some(segment) = segment {
        result["segment"] = json!(segment.number);
    }
    result
}

async fn source(
    client: &Client,
    route: &str,
    manifest: &Manifest,
    instance: &Id,
    minimum: DecimalU64,
) -> Result<Option<Source>> {
    match client.checked_get::<Source>(route).await {
        Ok(source) => {
            if &source.instance_id != instance
                || source.published_commit < minimum
                || source.partition != manifest.partition
                || source.schema_version.unwrap_or(DecimalU64::new(1))
                    != manifest.schema_version.unwrap_or(DecimalU64::new(1))
            {
                return Err(reconcile());
            }
            Ok(Some(source))
        }
        Err(error) if error.code == "UNKNOWN_SOURCE" => Ok(None),
        Err(error) => Err(error),
    }
}

struct ImportCheck {
    planned_offset: u64,
    remaining_transactions: usize,
    remaining_records: usize,
    keys: Option<RemainingKeys>,
}

impl ImportCheck {
    fn new(confirmed: u64, include_capacity: bool) -> Self {
        Self {
            planned_offset: confirmed,
            remaining_transactions: 0,
            remaining_records: 0,
            keys: include_capacity.then(RemainingKeys::default),
        }
    }

    fn report(
        self,
        manifest: &Manifest,
        segment: Option<&Segment>,
        progress: &Progress,
        existing: Option<&Source>,
        published: DecimalU64,
    ) -> Result<Value> {
        let partition_ended = existing.is_some_and(|source| source.partition_ended);
        if partition_ended && self.remaining_transactions != 0 {
            return Err(Error::new(
                "IMPORT_PARTITION_ENDED",
                "the source partition has ended",
            ));
        }
        let source_offset = existing.map(|source| source.high_water);
        let pending = progress.pending.as_ref().map(|position| position.offset);
        let state = match (source_offset, pending) {
            (None, _) => "not_registered",
            (Some(offset), Some(pending)) if offset == pending => "committed_pending",
            (_, Some(_)) => "pending",
            (_, None) if self.remaining_transactions == 0 => "complete",
            _ => "synchronized",
        };
        let mut result = json!({
            "published_commit": published,
            "source_id": manifest.source_id,
            "partition": manifest.partition,
            "state": state,
            "partition_ended": partition_ended,
            "confirmed_offset": DecimalU64::new(progress.high_water()),
            "pending_offset": pending,
            "source_offset": source_offset,
            "planned_offset": DecimalU64::new(self.planned_offset),
            "remaining_transactions": self.remaining_transactions,
            "remaining_records": self.remaining_records,
        });
        if let Some(segment) = segment {
            result["segment"] = json!(segment.number);
            result["previous_offset"] = json!(segment.previous_offset);
        }
        Ok(result)
    }
}

fn preflight_requests(
    mut transactions: Transactions<'_>,
    limits: &Limits,
    progress: &Progress,
    recovered: Option<&Source>,
    primary_key: Option<usize>,
) -> Result<ImportCheck> {
    let mut checked = ImportCheck::new(progress.high_water(), primary_key.is_some());
    let mut pending = progress.pending.as_ref();
    while let Some(batch) = transactions.next(progress.confirmed.as_ref())? {
        checked.planned_offset = batch.request.offset.get();
        if pending.take().is_some_and(|saved| saved != &batch.position) {
            return Err(reconcile());
        }
        if let Some(source) = recovered.filter(|source| source.high_water == batch.request.offset) {
            verify_receipt(
                source.latest_receipt.as_ref().ok_or_else(reconcile)?,
                &batch,
                progress,
                source.published_commit,
            )?;
            continue;
        }
        check_request_bounds(&batch, limits.request_bytes, limits.max_batch_ops.get())?;
        checked.remaining_transactions += 1;
        checked.remaining_records += batch.request.events.len();
        if let Some(keys) = &mut checked.keys {
            keys.add_batch(
                &batch.request,
                primary_key.expect("capacity check primary key"),
            )?;
        }
    }
    if pending.is_some() {
        return Err(reconcile());
    }
    Ok(checked)
}

struct GroupSize {
    rows: usize,
    start_byte: usize,
    encoded_bytes: usize,
    mutation_bytes: usize,
}

pub(super) struct GroupPlan {
    pub(super) transaction_rows: Option<Vec<usize>>,
    pub(super) total_rows: u64,
}

pub(super) fn plan_groups(
    mut transactions: Transactions<'_>,
    table_id: &Id,
    row_limit: usize,
    byte_limit: usize,
    previous_offset: u64,
) -> Result<GroupPlan> {
    let mut groups = None;
    let mut group_number = 1;
    let mut current: Option<GroupSize> = None;
    let mut total_rows = 0;
    // The generated manifest supplies one validated record at a time for planning.
    while let Some(mut record) = transactions.next(None)? {
        total_rows += 1;
        let event = &record.request.events[0];
        let event_bytes = encoded_size(event, byte_limit).ok_or_else(|| request_limit(&record))?;
        // An event can contribute at most one staged mutation. Use that upper bound even when keys repeat.
        let mutation_bytes = encoded_size(
            &event.change.mutation(table_id),
            MAX_MUTATION_BATCH_BYTES - 2,
        )
        .ok_or_else(|| request_limit(&record))?;
        current = match current.take() {
            Some(mut group)
                if group.rows < row_limit
                    && group.encoded_bytes + 1 + event_bytes <= byte_limit
                    && group.mutation_bytes + 1 + mutation_bytes <= MAX_MUTATION_BATCH_BYTES
                    && record.position.next_byte - group.start_byte <= MAX_TRANSACTION_BYTES =>
            {
                group.rows += 1;
                group.encoded_bytes += 1 + event_bytes;
                group.mutation_bytes += 1 + mutation_bytes;
                Some(group)
            }
            finished => {
                if let Some(group) = finished {
                    record_group(&mut groups, group_number, group.rows)?;
                    group_number += 1;
                }
                record.request.offset = absolute_offset(previous_offset, group_number)?;
                record.request.events.clear();
                // The empty array includes both brackets. Each later event adds one comma.
                let overhead = encoded_size(&record.request, byte_limit)
                    .ok_or_else(|| request_limit(&record))?;
                if overhead + event_bytes > byte_limit {
                    return Err(request_limit(&record));
                }
                Some(GroupSize {
                    rows: 1,
                    start_byte: record.start_byte,
                    encoded_bytes: overhead + event_bytes,
                    mutation_bytes: 2 + mutation_bytes,
                })
            }
        };
    }
    if let Some(group) = current {
        record_group(&mut groups, group_number, group.rows)?;
    }
    Ok(GroupPlan {
        transaction_rows: groups,
        total_rows,
    })
}

fn absolute_offset(previous_offset: u64, group_number: u64) -> Result<DecimalU64> {
    previous_offset
        .checked_add(group_number)
        .map(DecimalU64::new)
        .ok_or_else(|| {
            Error::new(
                "IMPORT_MANIFEST",
                "the file would exceed the remaining source offsets",
            )
        })
}

fn record_group(groups: &mut Option<Vec<usize>>, group_number: u64, rows: usize) -> Result<()> {
    if rows == 1 && groups.is_none() {
        return Ok(());
    }
    // Even single-digit sizes and commas at this count exceed the manifest budget.
    if group_number > MAX_MANIFEST_BYTES / 2 {
        return Err(Error::new(
            "IMPORT_MANIFEST",
            "grouped import manifest exceeds its byte limit",
        ));
    }
    groups
        .get_or_insert_with(|| vec![1; (group_number - 1) as usize])
        .push(rows);
    Ok(())
}

fn encoded_size(value: &impl Serialize, limit: usize) -> Option<usize> {
    let mut budget = ByteBudget(limit);
    serde_json::to_writer(&mut budget, value).ok()?;
    Some(limit - budget.0)
}

pub(super) fn check_request_bounds(
    batch: &Batch,
    request_bytes: usize,
    max_batch_ops: u64,
) -> Result<()> {
    let max_bytes = request_bytes.min(BODY_LIMIT);
    if batch.request.events.len() as u64 > max_batch_ops
        || serde_json::to_writer(ByteBudget(max_bytes), &batch.request).is_err()
    {
        return Err(request_limit(batch));
    }
    Ok(())
}

fn request_limit(batch: &Batch) -> Error {
    at_record(
        Error::new(
            "IMPORT_LIMIT",
            "encoded transaction exceeds the daemon batch limit",
        ),
        batch.start_line,
        batch.start_byte,
    )
}

fn verify_receipt(
    receipt: &SourceReceipt,
    batch: &Batch,
    progress: &Progress,
    published: DecimalU64,
) -> Result<()> {
    if receipt.offset != batch.request.offset
        || receipt.commit.get() == 0
        || receipt.commit > published
        || progress
            .confirmed
            .as_ref()
            .is_some_and(|confirmed| receipt.commit <= confirmed.receipt.commit)
        || receipt.outcomes.len() != batch.request.events.len()
        || receipt.changed_key_count.get() > batch.request.events.len() as u64
    {
        return Err(reconcile());
    }
    Ok(())
}

struct ByteBudget(usize);

impl Write for ByteBudget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("request exceeds byte limit"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn delivery_error(error: Error) -> Error {
    if matches!(
        error.code.as_str(),
        "CLIENT_NETWORK" | "CLIENT_PROTOCOL" | "OUTCOME_UNKNOWN"
    ) {
        return Error::new(
            "OUTCOME_UNKNOWN",
            "rerun this live import with the same manifest and input",
        );
    }
    error
}
