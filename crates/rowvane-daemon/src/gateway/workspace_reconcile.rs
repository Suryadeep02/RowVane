use super::{
    GatewayDirectory,
    cold::GatewayClientCut,
    runtime::open_guarded_ledger,
    workspace_backup::{WorkspaceBackup, verify_workspace_backup_protected},
    workspace_restore_marker,
};
use rowvane_core::{
    Error, Result, canonical,
    durable::{DecimalU64, Id, StableReceipt},
    storage::{BackupLimits, ColdSource, StoreOptions},
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};

#[derive(Serialize)]
pub(crate) struct ReconciliationReport {
    #[serde(flatten)]
    observation: Observation,
    report_sha256: String,
}

#[derive(Serialize)]
struct Observation {
    kind: &'static str,
    format_version: &'static str,
    instance_id: Id,
    producer_id: Id,
    registration_commit: DecimalU64,
    restored: ObservedCut,
    comparison: Option<ObservedCut>,
    submission_evidence: Vec<SubmissionEvidence>,
}

#[derive(Serialize)]
struct ObservedCut {
    cut_sha256: String,
    package_sha256: Option<String>,
    engine_commit: DecimalU64,
    engine_high_water: DecimalU64,
    ledger_high_water: DecimalU64,
    engine_receipt: Option<StableReceipt>,
    ledger_receipt: Option<StableReceipt>,
    clients: Vec<GatewayClientCut>,
}

impl ObservedCut {
    fn from_backup(backup: WorkspaceBackup, bound_package: bool) -> Result<Self> {
        let cut = serde_json::json!({
            "instance_id": backup.engine.instance_id,
            "engine_commit": backup.engine.commit,
            "engine_index_sha256": backup.engine.index_sha256,
            "logical_sha256": backup.engine.logical_sha256,
            "derived_sha256": backup.engine.derived_sha256,
            "gateway": backup.gateway,
        });
        Ok(Self {
            cut_sha256: digest(&cut)?,
            package_sha256: bound_package.then(|| backup.fingerprint()).transpose()?,
            engine_commit: backup.engine.commit,
            engine_high_water: backup.gateway.engine_high_water,
            ledger_high_water: backup.gateway.ledger_high_water,
            engine_receipt: backup.gateway.engine_receipt,
            ledger_receipt: backup.gateway.ledger_receipt,
            clients: backup.gateway.clients,
        })
    }
}

#[derive(Serialize)]
struct SubmissionEvidence {
    slot: u32,
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    request_sha256: String,
    restored_disposition: String,
    comparison_disposition: String,
}

fn submission_evidence(
    restored: &ObservedCut,
    comparison: Option<&ObservedCut>,
) -> Vec<SubmissionEvidence> {
    let mut seen = BTreeMap::new();
    for (side, cut) in [Some(restored), comparison].into_iter().enumerate() {
        let Some(cut) = cut else { continue };
        for client in &cut.clients {
            if let (Some(id), Some(hash), Some(disposition)) = (
                &client.submission_id,
                &client.request_sha256,
                &client.disposition,
            ) {
                let key = (
                    client.slot,
                    client.generation.get(),
                    client.high_water.get(),
                    id.clone(),
                    hash.clone(),
                );
                let histories = seen
                    .entry(key)
                    .or_insert_with(|| ["unknown".into(), "unknown".into()]);
                histories[side] = disposition.clone();
            }
        }
    }
    seen.into_iter()
        .map(
            |(
                (slot, generation, sequence, submission_id, request_sha256),
                [restored, comparison],
            )| {
                SubmissionEvidence {
                    slot,
                    generation: DecimalU64::new(generation),
                    sequence: DecimalU64::new(sequence),
                    submission_id,
                    request_sha256,
                    restored_disposition: restored,
                    comparison_disposition: comparison,
                }
            },
        )
        .collect()
}

pub(crate) fn inspect_reconciliation(
    workspace: &Path,
    comparison: Option<&Path>,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<ReconciliationReport> {
    let root = GatewayDirectory::open(workspace).map_err(|_| workspace_error())?;
    let gateway =
        GatewayDirectory::open(&root.path.join("gateway")).map_err(|_| workspace_error())?;
    let data = root.path.join("engine");
    let restored = workspace_restore_marker(&data, Some(&gateway))
        .map_err(|_| workspace_error())?
        .ok_or_else(workspace_error)?;
    // Use the stopped read-only engine path and hold both writer locks while
    // verifying the guarded cut and the independently captured comparison.
    let engine = ColdSource::open(&data, options.limits.clone())?;
    if !engine
        .restore_status()
        .is_some_and(|guard| restored.backup.engine.matches_restore(guard))
    {
        return Err(workspace_error());
    }
    let captured = &restored.backup.gateway;
    let mut producers = engine
        .producer_inventory()
        .filter(|entry| entry.gateway_managed);
    if producers.next().map(|entry| entry.producer_id) != Some(&captured.producer_id)
        || producers.next().is_some()
    {
        return Err(workspace_error());
    }
    let _ledger = open_guarded_ledger(
        &gateway,
        engine.instance_id(),
        captured,
        &engine.producer_status(&captured.producer_id)?,
    )?;
    let comparison = comparison
        .map(|package| {
            let other =
                verify_workspace_backup_protected(package, &options.limits, limits, &[&root.path])?;
            validate_comparison(&restored.backup, &other)?;
            ObservedCut::from_backup(other, true)
        })
        .transpose()?;
    root.verify().map_err(|_| workspace_error())?;
    gateway.verify().map_err(|_| workspace_error())?;
    let producer_id = captured.producer_id.clone();
    let registration_commit = captured.registration_commit;
    let bound_package = restored.has_bound_package();
    let restored = ObservedCut::from_backup(restored.backup, bound_package)?;
    let submission_evidence = submission_evidence(&restored, comparison.as_ref());
    let observation = Observation {
        kind: "rowvane_workspace_reconciliation",
        format_version: "1",
        instance_id: engine.instance_id().clone(),
        producer_id,
        registration_commit,
        restored,
        comparison,
        submission_evidence,
    };
    let data = serde_json::to_value(&observation).map_err(|_| workspace_error())?;
    let report_sha256 = digest(&data)?;
    Ok(ReconciliationReport {
        observation,
        report_sha256,
    })
}

fn digest(value: &serde_json::Value) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(canonical::encode(value)?)))
}

fn validate_comparison(base: &WorkspaceBackup, other: &WorkspaceBackup) -> Result<()> {
    if other.engine.instance_id != base.engine.instance_id
        || other.gateway.producer_id != base.gateway.producer_id
        || other.gateway.registration_commit != base.gateway.registration_commit
        || other.engine.commit.get() < base.engine.commit.get()
        || other.gateway.engine_high_water.get() < base.gateway.engine_high_water.get()
        || other.gateway.ledger_high_water.get() < base.gateway.ledger_high_water.get()
        || !base.gateway.clients.iter().all(|previous| {
            other
                .gateway
                .clients
                .iter()
                .any(|current| current.slot == previous.slot && follows_client(previous, current))
        })
        || (other.engine.commit == base.engine.commit
            && (other.engine.logical_sha256 != base.engine.logical_sha256
                || other.engine.derived_sha256 != base.engine.derived_sha256))
    {
        return Err(Error::new(
            "RECONCILIATION_HISTORY_MISMATCH",
            "comparison needs the same workspace identity and matching or later engine and gateway cuts",
        ));
    }
    Ok(())
}

fn follows_client(previous: &GatewayClientCut, current: &GatewayClientCut) -> bool {
    if current.generation != previous.generation {
        return current.generation.get() > previous.generation.get();
    }
    if current.active && !previous.active {
        return false;
    }
    if current.high_water != previous.high_water {
        return current.high_water.get() > previous.high_water.get();
    }
    if current.submission_id != previous.submission_id
        || current.request_sha256 != previous.request_sha256
    {
        return false;
    }
    match previous.disposition.as_deref() {
        None => current.disposition.is_none(),
        Some("accepted") => matches!(
            current.disposition.as_deref(),
            Some("accepted" | "assigned" | "committed" | "rejected" | "acknowledged")
        ),
        Some("assigned") => matches!(
            current.disposition.as_deref(),
            Some("assigned" | "committed" | "rejected" | "acknowledged")
        ),
        Some("committed" | "rejected") => {
            current.disposition == previous.disposition
                || current.disposition.as_deref() == Some("acknowledged")
        }
        _ => current.disposition == previous.disposition,
    }
}

fn workspace_error() -> Error {
    Error::new(
        "RECONCILIATION_WORKSPACE",
        "inspection requires a completed stopped paired restore",
    )
}
