use super::{
    GatewayDirectory, WorkspaceRestore,
    cold::{existing_file, open_at, owner_file},
    workspace_reconcile::{
        ComparisonPackage, ReconciliationReport, StoppedReconciliation, SubmissionEvidence, digest,
        observed_restored_cut, open_reconciliation,
    },
    workspace_restore_marker,
};
use crate::{session, snapshot_export::ResultFile};
use rowvane_core::{
    Error, Result, canonical,
    durable::{DecimalU64, Id},
    storage::{BackupLimits, ColdSource, ReconciledWriteAuthority, StoreOptions},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
};

const DECISION_FILE: &std::ffi::CStr = c"WORKSPACE_RECONCILIATION";
const DECISION_TEMP: &std::ffi::CStr = c"WORKSPACE_RECONCILIATION.tmp";
const MAX_DOCUMENT_BYTES: u64 = 64 * 1024;
pub(crate) const MAX_DECISIONS: usize = 32;
const KIND: &str = "rowvane_workspace_decisions";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DecisionPoint {
    Synchronized,
    Replaced,
    Published,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Confirmation<A = DecisionAction> {
    operation_id: Id,
    report_sha256: String,
    decisions: Vec<Decision<A>>,
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Decision<A = DecisionAction> {
    #[serde(skip_serializing_if = "Option::is_none")]
    authority_epoch: Option<Id>,
    slot: u32,
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    request_sha256: String,
    action: A,
    #[serde(skip_serializing_if = "Option::is_none")]
    new_request_sha256: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DecisionAction {
    Discard,
    Reapply,
}

#[derive(Serialize)]
pub(crate) struct DecisionCheck {
    operation_id: Id,
    report_sha256: String,
    decision_count: usize,
    #[serde(flatten)]
    status: DecisionCheckStatus,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum DecisionCheckStatus {
    Valid,
    AlreadyRecorded { receipt_sha256: String },
}

enum ValidatedConfirmation {
    Unrecorded {
        confirmation: Confirmation,
        report: Value,
    },
    Recorded(DecisionReceipt),
}

#[derive(Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DecisionReceipt {
    kind: String,
    format_version: String,
    operation_id: Id,
    pub(super) authority_epoch: Id,
    report_sha256: String,
    report: Value,
    decisions: Vec<Decision>,
    pub(super) receipt_sha256: String,
}

#[derive(Serialize)]
pub(super) struct ReviewedReapplication {
    pub(super) review: u32,
    pub(super) submission_id: Id,
    pub(super) new_request_sha256: String,
    pub(super) review_sha256: String,
}

impl DecisionReceipt {
    pub(super) fn authority(&self, restored_commit: DecimalU64) -> ReconciledWriteAuthority {
        ReconciledWriteAuthority {
            epoch: self.authority_epoch.clone(),
            restored_commit,
            decision_sha256: self.receipt_sha256.clone(),
        }
    }

    pub(super) fn reapplications(&self) -> Result<Vec<ReviewedReapplication>> {
        self.decisions
            .iter()
            .enumerate()
            .filter(|(_, decision)| decision.action == DecisionAction::Reapply)
            .map(|(index, decision)| {
                Ok(ReviewedReapplication {
                    review: index as u32 + 1,
                    submission_id: decision.submission_id.clone(),
                    new_request_sha256: decision
                        .new_request_sha256
                        .clone()
                        .ok_or_else(corrupt_receipt)?,
                    review_sha256: digest(&serde_json::to_value(decision).map_err(|_| invalid())?)?,
                })
            })
            .collect()
    }
}

impl Decision {
    fn matches(&self, evidence: &SubmissionEvidence) -> bool {
        self.authority_epoch == evidence.authority_epoch
            && self.slot == evidence.slot
            && self.generation == evidence.generation
            && self.sequence == evidence.sequence
            && self.submission_id == evidence.submission_id
            && self.request_sha256 == evidence.request_sha256
    }
}

pub(crate) fn prepare_reconciliation_decisions(
    workspace: &Path,
    comparison: Option<ComparisonPackage<'_>>,
    output: Option<&Path>,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<Confirmation<Option<DecisionAction>>> {
    let mut stopped = open_reconciliation(workspace, options)?;
    if prior_receipt(&stopped)?.is_some() {
        return Err(decision_conflict());
    }
    let package = output
        .and(comparison)
        .map(|package| GatewayDirectory::open(package.path).map_err(|_| draft_output()))
        .transpose()?;
    let comparison = comparison.map(|input| ComparisonPackage {
        path: package.as_ref().map_or(input.path, |root| &root.path),
        ..input
    });
    let report = stopped.report(comparison, limits)?;
    let decisions = report
        .decisions_needed()
        .take(MAX_DECISIONS + 1)
        .map(|entry| Decision {
            authority_epoch: entry.authority_epoch.clone(),
            slot: entry.slot,
            generation: entry.generation,
            sequence: entry.sequence,
            submission_id: entry.submission_id.clone(),
            request_sha256: entry.request_sha256.clone(),
            action: None,
            new_request_sha256: None,
        })
        .collect::<Vec<_>>();
    if decisions.len() > MAX_DECISIONS {
        return Err(invalid());
    }
    let draft = Confirmation {
        operation_id: Id::new(&session::random_id().map_err(|_| storage())?)?,
        report_sha256: report.report_sha256,
        decisions,
    };
    let mut bytes = serde_json::to_vec_pretty(&draft).map_err(|_| invalid())?;
    bytes.push(b'\n');
    if bytes.len() as u64 > MAX_DOCUMENT_BYTES {
        return Err(invalid());
    }
    if let Some(output) = output {
        let mut protected = vec![&stopped.root.folder];
        if let Some(package) = &package {
            package.verify().map_err(|_| draft_output())?;
            protected.push(&package.folder);
        }
        let staged = ResultFile::new_outside(output, &protected).map_err(|_| draft_output())?;
        let mut file = staged.data_file().map_err(|_| draft_output())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .and_then(|_| staged.publish(&file))
            .map_err(|_| draft_output())?;
    }
    Ok(draft)
}

pub(crate) fn check_reconciliation_decisions(
    workspace: &Path,
    comparison: Option<ComparisonPackage<'_>>,
    confirmation: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<DecisionCheck> {
    let (_stopped, checked) =
        validate_confirmation(workspace, comparison, confirmation, options, limits)?;
    Ok(match checked {
        ValidatedConfirmation::Unrecorded {
            confirmation,
            report,
        } => {
            let prospective_epoch = confirmation.operation_id.clone();
            let receipt = build_receipt(prospective_epoch, confirmation, report)?;
            encode_bounded(&receipt)?;
            DecisionCheck {
                operation_id: receipt.operation_id,
                report_sha256: receipt.report_sha256,
                decision_count: receipt.decisions.len(),
                status: DecisionCheckStatus::Valid,
            }
        }
        ValidatedConfirmation::Recorded(receipt) => DecisionCheck {
            operation_id: receipt.operation_id,
            report_sha256: receipt.report_sha256,
            decision_count: receipt.decisions.len(),
            status: DecisionCheckStatus::AlreadyRecorded {
                receipt_sha256: receipt.receipt_sha256,
            },
        },
    })
}

pub(crate) fn record_reconciliation_decisions(
    workspace: &Path,
    comparison: Option<ComparisonPackage<'_>>,
    confirmation: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<DecisionReceipt> {
    record_decisions_observed(workspace, comparison, confirmation, options, limits, |_| {})
}

pub(super) fn record_decisions_observed(
    workspace: &Path,
    comparison: Option<ComparisonPackage<'_>>,
    confirmation: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
    observe: impl FnMut(DecisionPoint),
) -> Result<DecisionReceipt> {
    let (stopped, checked) =
        validate_confirmation(workspace, comparison, confirmation, options, limits)?;
    match checked {
        ValidatedConfirmation::Recorded(prior) => {
            synchronize_receipt(&stopped.root)?;
            Ok(prior)
        }
        ValidatedConfirmation::Unrecorded {
            confirmation,
            report,
        } => {
            let epoch = Id::new(&session::random_id().map_err(|_| storage())?)?;
            let receipt = build_receipt(epoch, confirmation, report)?;
            publish_receipt(&stopped.root, &receipt, observe)?;
            Ok(receipt)
        }
    }
}

fn validate_confirmation(
    workspace: &Path,
    comparison: Option<ComparisonPackage<'_>>,
    confirmation: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<(StoppedReconciliation, ValidatedConfirmation)> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(confirmation)
        .map_err(|_| invalid())?;
    let input = file.metadata().map_err(|_| invalid())?;
    let (mut confirmation, _) = read_document::<Confirmation>(file)?;
    let mut stopped = open_reconciliation(workspace, options)?;
    match existing_file(&stopped.root, DECISION_TEMP, libc::O_RDONLY) {
        Ok(pending) => {
            let pending = pending.metadata().map_err(|_| storage())?;
            if (input.dev(), input.ino()) == (pending.dev(), pending.ino()) {
                return Err(invalid());
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(storage()),
    }
    if let Some(prior) = prior_receipt(&stopped)? {
        confirmation.decisions.sort();
        if prior.operation_id != confirmation.operation_id
            || prior.report_sha256 != confirmation.report_sha256
            || prior.decisions != confirmation.decisions
        {
            return Err(decision_conflict());
        }
        return Ok((stopped, ValidatedConfirmation::Recorded(prior)));
    }
    let verified = stopped.report(comparison, limits)?;
    check_decisions(&verified, &mut confirmation)?;
    let report = serde_json::to_value(verified).map_err(|_| invalid())?;
    Ok((
        stopped,
        ValidatedConfirmation::Unrecorded {
            confirmation,
            report,
        },
    ))
}

fn prior_receipt(stopped: &StoppedReconciliation) -> Result<Option<DecisionReceipt>> {
    match existing_file(&stopped.root, DECISION_FILE, libc::O_RDONLY) {
        Ok(file) => verify_receipt(&stopped.restored, file).map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(storage()),
    }
}

fn build_receipt(
    authority_epoch: Id,
    confirmation: Confirmation,
    report: Value,
) -> Result<DecisionReceipt> {
    let mut receipt = DecisionReceipt {
        kind: KIND.into(),
        format_version: "1".into(),
        operation_id: confirmation.operation_id,
        authority_epoch,
        report_sha256: confirmation.report_sha256,
        report,
        decisions: confirmation.decisions,
        receipt_sha256: String::new(),
    };
    receipt.receipt_sha256 = checksum(&receipt)?;
    Ok(receipt)
}

pub(crate) fn inspect_reconciliation_decisions(
    workspace: &Path,
    options: &StoreOptions,
    _limits: &BackupLimits,
) -> Result<DecisionReceipt> {
    let root = GatewayDirectory::open(workspace).map_err(|_| storage())?;
    let directory = GatewayDirectory::open(&root.path.join("gateway")).map_err(|_| storage())?;
    let data = root.path.join("engine");
    let restored = workspace_restore_marker(&data, Some(&directory))
        .map_err(|_| storage())?
        .ok_or_else(storage)?;
    let engine = ColdSource::open_with_options(&data, options)?;
    if let Some(authority) = engine.write_authority() {
        let receipt = read_receipt(&root, &restored)?;
        if &receipt.authority(restored.backup.engine.commit) != authority {
            return Err(corrupt_receipt());
        }
        synchronize_receipt(&root)?;
        return Ok(receipt);
    }
    drop(engine);
    let stopped = open_reconciliation(workspace, options)?;
    let receipt = read_receipt(&stopped.root, &stopped.restored)?;
    synchronize_receipt(&stopped.root)?;
    Ok(receipt)
}

pub(super) fn read_receipt(
    root: &GatewayDirectory,
    restored: &WorkspaceRestore,
) -> Result<DecisionReceipt> {
    let file = existing_file(root, DECISION_FILE, libc::O_RDONLY).map_err(|_| storage())?;
    verify_receipt(restored, file)
}

fn verify_receipt(restored: &WorkspaceRestore, file: File) -> Result<DecisionReceipt> {
    let (prior, bytes) = read_document::<DecisionReceipt>(file)?;
    let mut sealed_report = prior.report.clone();
    let report_digest = sealed_report
        .as_object_mut()
        .and_then(|object| object.remove("report_sha256"));
    if prior.kind != KIND
        || prior.format_version != "1"
        || encode(&prior)? != bytes
        || checksum(&prior)? != prior.receipt_sha256
        || report_digest.as_ref().and_then(Value::as_str) != Some(prior.report_sha256.as_str())
        || digest(&sealed_report)? != prior.report_sha256
        || sealed_report["instance_id"].as_str()
            != Some(restored.backup.engine.instance_id.as_str())
        || sealed_report["producer_id"].as_str()
            != Some(restored.backup.gateway.producer_id.as_str())
        || sealed_report["registration_commit"]
            != serde_json::to_value(restored.backup.gateway.registration_commit)
                .map_err(|_| invalid())?
        || sealed_report["restored"] != observed_restored_cut(restored)?
    {
        return Err(corrupt_receipt());
    }
    Ok(prior)
}

fn corrupt_receipt() -> Error {
    Error::new(
        "CORRUPT_RECONCILIATION_RECEIPT",
        "the recorded decision receipt does not match the restored workspace",
    )
}

fn checksum(receipt: &DecisionReceipt) -> Result<String> {
    let mut value = serde_json::to_value(receipt).map_err(|_| invalid())?;
    value
        .as_object_mut()
        .ok_or_else(invalid)?
        .remove("receipt_sha256");
    digest(&value)
}

fn check_decisions(report: &ReconciliationReport, confirmation: &mut Confirmation) -> Result<()> {
    if confirmation.report_sha256 != report.report_sha256 {
        return Err(Error::new(
            "RECONCILIATION_REPORT_CHANGED",
            "regenerate and review the reconciliation report before recording decisions",
        ));
    }
    if confirmation.decisions.len() > MAX_DECISIONS {
        return Err(invalid());
    }
    confirmation.decisions.sort();
    let mut required = report.decisions_needed();
    for decision in &confirmation.decisions {
        if !required.next().is_some_and(|entry| decision.matches(entry))
            || match decision.action {
                DecisionAction::Discard => decision.new_request_sha256.is_some(),
                DecisionAction::Reapply => {
                    !decision.new_request_sha256.as_deref().is_some_and(sha256)
                }
            }
        {
            return Err(invalid());
        }
    }
    if required.next().is_some() {
        return Err(invalid());
    }
    Ok(())
}

fn sha256(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn read_document<T: DeserializeOwned>(file: File) -> Result<(T, Vec<u8>)> {
    let meta = file.metadata().map_err(|_| invalid())?;
    if !meta.is_file() || meta.len() > MAX_DOCUMENT_BYTES {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(MAX_DOCUMENT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    if bytes.len() as u64 > MAX_DOCUMENT_BYTES {
        return Err(invalid());
    }
    let source = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    let value = canonical::parse_json(source).map_err(|_| invalid())?;
    Ok((serde_json::from_value(value).map_err(|_| invalid())?, bytes))
}

fn encode(receipt: &DecisionReceipt) -> Result<Vec<u8>> {
    canonical::encode(&serde_json::to_value(receipt).map_err(|_| invalid())?)
}

fn encode_bounded(receipt: &DecisionReceipt) -> Result<Vec<u8>> {
    let bytes = encode(receipt)?;
    if bytes.len() as u64 > MAX_DOCUMENT_BYTES {
        return Err(invalid());
    }
    Ok(bytes)
}

fn publish_receipt(
    root: &GatewayDirectory,
    receipt: &DecisionReceipt,
    mut observe: impl FnMut(DecisionPoint),
) -> Result<()> {
    let bytes = encode_bounded(receipt)?;
    let mut pending =
        open_at(root, DECISION_TEMP, libc::O_WRONLY | libc::O_CREAT).map_err(|_| storage())?;
    owner_file(&pending).map_err(|_| storage())?;
    pending
        .set_len(0)
        .and_then(|_| pending.write_all(&bytes))
        .and_then(|_| pending.sync_all())
        .map_err(|_| storage())?;
    observe(DecisionPoint::Synchronized);
    root.verify().map_err(|_| storage())?;
    // SAFETY: both names are NUL-terminated beneath the pinned root. The
    // coordinator holds both workspace locks across publication.
    if unsafe {
        libc::renameat(
            root.folder.as_raw_fd(),
            DECISION_TEMP.as_ptr(),
            root.folder.as_raw_fd(),
            DECISION_FILE.as_ptr(),
        )
    } != 0
    {
        return Err(storage());
    }
    observe(DecisionPoint::Replaced);
    synchronize_receipt(root)?;
    observe(DecisionPoint::Published);
    Ok(())
}

fn synchronize_receipt(root: &GatewayDirectory) -> Result<()> {
    root.verify()
        .and_then(|_| root.folder.sync_all())
        .map_err(|_| {
            Error::new(
                "RECONCILIATION_OUTCOME_UNKNOWN",
                "inspect or retry the same decision receipt to resolve its outcome",
            )
        })
}

fn invalid() -> Error {
    Error::new(
        "RECONCILIATION_DECISIONS",
        "provide one explicit valid decision for each unresolved retained submission",
    )
}

fn decision_conflict() -> Error {
    Error::new(
        "RECONCILIATION_DECISION_CONFLICT",
        "the workspace already has a decision receipt for a different confirmation",
    )
}

fn draft_output() -> Error {
    Error::new(
        "RECONCILIATION_DRAFT_OUTPUT",
        "provide a new output path outside the restored workspace and comparison package",
    )
}

fn storage() -> Error {
    Error::new(
        "RECONCILIATION_DECISION_IO",
        "could not write the decision receipt to the stopped restored workspace",
    )
}
