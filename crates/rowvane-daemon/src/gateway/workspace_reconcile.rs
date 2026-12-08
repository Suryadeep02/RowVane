use super::{
    GatewayDirectory, WorkspaceRestore,
    cold::{ClientReceipts, GatewayClientCut},
    ledger::{Ledger, Receipt},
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
    pub(super) report_sha256: String,
}

pub(super) struct StoppedReconciliation {
    pub(super) root: GatewayDirectory,
    pub(super) restored: WorkspaceRestore,
    receipts: ClientReceipts,
    _ledger: Ledger,
    _engine: ColdSource,
}

pub(super) fn observed_restored_cut(restored: &WorkspaceRestore) -> Result<serde_json::Value> {
    let cut = ObservedCut::from_backup(
        &restored.backup,
        ClientReceipts::new(),
        restored.has_bound_package(),
    )?;
    serde_json::to_value(cut).map_err(|_| workspace_error())
}
impl ReconciliationReport {
    pub(super) fn decisions_needed(&self) -> impl Iterator<Item = &SubmissionEvidence> {
        self.observation
            .submission_evidence
            .iter()
            .filter(|entry| entry.requires_decision)
    }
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
    #[serde(skip_serializing_if = "Option::is_none")]
    authority_epoch: Option<Id>,
    engine_commit: DecimalU64,
    engine_high_water: DecimalU64,
    ledger_high_water: DecimalU64,
    engine_receipt: Option<StableReceipt>,
    ledger_receipt: Option<StableReceipt>,
    clients: Vec<GatewayClientCut>,
    #[serde(skip)]
    client_receipts: ClientReceipts,
}

impl ObservedCut {
    fn from_backup(
        backup: &WorkspaceBackup,
        client_receipts: ClientReceipts,
        bound_package: bool,
    ) -> Result<Self> {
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
            authority_epoch: backup.gateway.authority_epoch.clone(),
            engine_commit: backup.engine.commit,
            engine_high_water: backup.gateway.engine_high_water,
            ledger_high_water: backup.gateway.ledger_high_water,
            engine_receipt: backup.gateway.engine_receipt.clone(),
            ledger_receipt: backup.gateway.ledger_receipt.clone(),
            clients: backup.gateway.clients.clone(),
            client_receipts,
        })
    }
}

#[derive(Serialize)]
pub(super) struct SubmissionEvidence {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) authority_epoch: Option<Id>,
    pub(super) slot: u32,
    pub(super) generation: DecimalU64,
    pub(super) sequence: DecimalU64,
    pub(super) submission_id: Id,
    pub(super) request_sha256: String,
    restored_disposition: String,
    comparison_disposition: String,
    restored_receipt: Option<Receipt>,
    comparison_receipt: Option<Receipt>,
    requires_decision: bool,
}

#[derive(Default)]
struct RetainedOutcome {
    disposition: Option<String>,
    receipt: Option<Receipt>,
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
                    cut.authority_epoch.clone(),
                    client.slot,
                    client.generation.get(),
                    client.high_water.get(),
                    id.clone(),
                    hash.clone(),
                );
                let histories: &mut [RetainedOutcome; 2] = seen.entry(key).or_default();
                let receipt = cut.client_receipts.get(&client.slot).cloned().or_else(|| {
                    if disposition == "assigned" && cut.engine_high_water > cut.ledger_high_water {
                        cut.engine_receipt.clone().map(Receipt::Committed)
                    } else {
                        None
                    }
                });
                histories[side] = RetainedOutcome {
                    disposition: Some(disposition.clone()),
                    receipt,
                };
            }
        }
    }
    seen.into_iter()
        .map(
            |(
                (authority_epoch, slot, generation, sequence, submission_id, request_sha256),
                [restored, comparison],
            )| {
                let later_rejected = matches!(comparison.receipt, Some(Receipt::Rejected { .. }))
                    || comparison.disposition.as_deref() == Some("fenced");
                let requires_decision = !later_rejected
                    && match restored.disposition.as_deref() {
                        Some("accepted" | "assigned") => restored.receipt.is_none(),
                        None => {
                            matches!(
                                comparison.disposition.as_deref(),
                                Some("accepted" | "assigned" | "committed")
                            ) || matches!(comparison.receipt, Some(Receipt::Committed(_)))
                        }
                        _ => false,
                    };
                SubmissionEvidence {
                    authority_epoch,
                    slot,
                    generation: DecimalU64::new(generation),
                    sequence: DecimalU64::new(sequence),
                    submission_id,
                    request_sha256,
                    restored_disposition: restored.disposition.unwrap_or_else(|| "unknown".into()),
                    comparison_disposition: comparison
                        .disposition
                        .unwrap_or_else(|| "unknown".into()),
                    restored_receipt: restored.receipt,
                    comparison_receipt: comparison.receipt,
                    requires_decision,
                }
            },
        )
        .collect()
}

#[derive(Clone, Copy)]
pub(crate) struct ComparisonPackage<'a> {
    pub path: &'a Path,
    pub options: &'a StoreOptions,
}

pub(crate) fn inspect_reconciliation(
    workspace: &Path,
    comparison: Option<ComparisonPackage<'_>>,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<ReconciliationReport> {
    open_reconciliation(workspace, options)?.report(comparison, limits)
}

pub(super) fn open_reconciliation(
    workspace: &Path,
    options: &StoreOptions,
) -> Result<StoppedReconciliation> {
    let root = GatewayDirectory::open(workspace).map_err(|_| workspace_error())?;
    let gateway =
        GatewayDirectory::open(&root.path.join("gateway")).map_err(|_| workspace_error())?;
    let data = root.path.join("engine");
    let restored = workspace_restore_marker(&data, Some(&gateway))
        .map_err(|_| workspace_error())?
        .ok_or_else(workspace_error)?;
    // Use the stopped read-only engine path and hold both writer locks while
    // verifying the guarded cut and the independently captured comparison.
    let engine = ColdSource::open_with_options(&data, options)?;
    if !engine
        .restore_status()
        .is_some_and(|guard| restored.backup.engine.matches_restore(guard))
    {
        return Err(workspace_error());
    }
    let captured = &restored.backup.gateway;
    {
        let mut producers = engine
            .producer_inventory()
            .filter(|entry| entry.gateway_managed);
        if producers.next().map(|entry| entry.producer_id) != Some(&captured.producer_id)
            || producers.next().is_some()
        {
            return Err(workspace_error());
        }
    }
    let (ledger, receipts) = open_guarded_ledger(
        &gateway,
        engine.instance_id(),
        captured,
        &engine.producer_status(&captured.producer_id)?,
        options.workspace_key.clone(),
    )?;
    root.verify().map_err(|_| workspace_error())?;
    gateway.verify().map_err(|_| workspace_error())?;
    Ok(StoppedReconciliation {
        root,
        restored,
        receipts,
        _ledger: ledger,
        _engine: engine,
    })
}

impl StoppedReconciliation {
    pub(super) fn report(
        &mut self,
        comparison: Option<ComparisonPackage<'_>>,
        limits: &BackupLimits,
    ) -> Result<ReconciliationReport> {
        let restored = &self.restored;
        let comparison = comparison
            .map(|package| {
                let (other, receipts, content) = verify_workspace_backup_protected(
                    package.path,
                    package.options,
                    limits,
                    &[&self.root.path],
                    Some(&restored.backup.engine),
                )?;
                let same_contents = if let Some(digest) = content {
                    self._engine.content_sha256()? == digest
                } else {
                    false
                };
                validate_comparison(&restored.backup, &other, same_contents)?;
                ObservedCut::from_backup(&other, receipts, true)
            })
            .transpose()?;
        self.root.verify().map_err(|_| workspace_error())?;
        let captured = &restored.backup.gateway;
        let restored = ObservedCut::from_backup(
            &restored.backup,
            self.receipts.clone(),
            restored.has_bound_package(),
        )?;
        let submission_evidence = submission_evidence(&restored, comparison.as_ref());
        let observation = Observation {
            kind: "rowvane_workspace_reconciliation",
            format_version: "1",
            instance_id: self._engine.instance_id().clone(),
            producer_id: captured.producer_id.clone(),
            registration_commit: captured.registration_commit,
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
}

pub(super) fn digest(value: &serde_json::Value) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(canonical::encode(value)?)))
}

fn validate_comparison(
    base: &WorkspaceBackup,
    other: &WorkspaceBackup,
    same_contents: bool,
) -> Result<()> {
    let same_authority = base.gateway.authority_epoch == other.gateway.authority_epoch;
    if other.engine.instance_id != base.engine.instance_id
        || other.gateway.producer_id != base.gateway.producer_id
        || other.gateway.registration_commit != base.gateway.registration_commit
        || other.engine.commit.get() < base.engine.commit.get()
        || (same_authority && !gateway_follows(base, other))
        || (other.engine.commit == base.engine.commit
            && ((!same_contents && other.engine.logical_sha256 != base.engine.logical_sha256)
                || other.engine.derived_sha256 != base.engine.derived_sha256))
    {
        return Err(Error::new(
            "RECONCILIATION_HISTORY_MISMATCH",
            "comparison needs the same workspace identity and matching or later engine and gateway cuts",
        ));
    }
    Ok(())
}

fn gateway_follows(base: &WorkspaceBackup, other: &WorkspaceBackup) -> bool {
    other.gateway.engine_high_water >= base.gateway.engine_high_water
        && other.gateway.ledger_high_water >= base.gateway.ledger_high_water
        && base.gateway.clients.iter().all(|previous| {
            other
                .gateway
                .clients
                .iter()
                .any(|current| current.slot == previous.slot && follows_client(previous, current))
        })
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
