use super::{
    Client, ProducerStatus, State, Status, files::ClientFiles, http, not_registered, prepare,
    reconcile, same_live_session,
};
use crate::{
    api::{
        ReadCut,
        transaction_check::{
            CAPABILITY, CheckState, Observation, REPORT_CAPABILITY, ReportSelector, SLOT_CAPABILITY,
        },
    },
    gateway::GatewayDirectory,
    snapshot_export::ResultFile,
    transport::BODY_LIMIT,
    write_proof::{self, WriteProof},
};
use rowvane_core::{Error, Result, durable::DecimalU64};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

struct ReadOnlyClient {
    files: ClientFiles,
    runtime: GatewayDirectory,
    client: Client,
    status: Status,
    state: State,
}

impl ReadOnlyClient {
    async fn open(runtime: &Path, directory: &Path) -> Result<Self> {
        let (files, anchored, session) = ClientFiles::open_read_only(directory, runtime)?;
        let client = Client::new(session)?;
        let status: Status = client.checked_get("/api/v1/status").await?;
        if status.api_major != 1
            || !status
                .capabilities
                .iter()
                .any(|capability| capability == "durable_receipts")
        {
            return Err(http::protocol());
        }
        let state = files.read_state()?.ok_or_else(not_registered)?;
        state.verify(&status)?;
        Ok(Self {
            files,
            runtime: anchored,
            client,
            status,
            state,
        })
    }

    async fn producer(&self) -> Result<Option<ProducerStatus>> {
        if self.state.key().is_some() {
            super::managed::require_identity(&self.status)?;
        }
        let found = self.state.find_producer(&self.client).await?;
        if found.as_ref().is_some_and(|producer| {
            producer.cut.published_commit < self.status.cut.published_commit
        }) {
            return Err(reconcile());
        }
        Ok(found)
    }

    fn verify_session(&self, runtime: &Path, directory: &Path) -> Result<()> {
        self.files.verify_path(directory)?;
        if !same_live_session(runtime, &self.runtime, &self.client)? {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "the live session changed during client inspection",
            ));
        }
        Ok(())
    }
}

pub(crate) async fn inspect_client(runtime: &Path, directory: &Path) -> Result<Value> {
    let observed = ReadOnlyClient::open(runtime, directory).await?;
    let state = &observed.state;
    let lifecycle = state
        .managed
        .as_ref()
        .and_then(|managed| managed.local_observation());
    let producer = if lifecycle.is_some() {
        None
    } else {
        observed.producer().await?
    };
    let mut pending_receipt = None;
    let outcome = match (lifecycle, state.registered, &producer) {
        (Some((outcome, _)), _, _) => outcome,
        (None, false, None) => "registration_unconfirmed",
        (None, false, Some(producer)) if state.matches_confirmed(producer) => "producer_present",
        (None, true, Some(producer)) if state.pending.is_some() => {
            if state.matches_confirmed(producer) {
                "pending_unconfirmed"
            } else {
                pending_receipt = Some(state.pending_receipt(producer)?);
                "pending_committed"
            }
        }
        (None, true, Some(producer)) if state.matches_confirmed(producer) => "synchronized",
        _ => return Err(reconcile()),
    };
    observed.verify_session(runtime, directory)?;
    let mut result = json!({
        "state":outcome, "instance_id":state.instance_id, "run_id":observed.client.run_id,
        "published_commit":producer.as_ref().map_or(observed.status.cut.published_commit, |producer| producer.cut.published_commit),
        "producer_id":state.producer_id, "authority_epoch":state.authority_epoch, "lifecycle":observed.status.lifecycle,
        "confirmed":state.confirmed,
        "pending":state.pending.as_ref().map(|pending| json!({
            "sequence":pending.sequence, "request_sha256":pending.sha256, "receipt":pending_receipt,
        })),
    });
    if let Some(key) = state.key() {
        result["key"] = json!(key);
        if let Some((_, Some(receipt))) = lifecycle {
            result["lifecycle_receipt"] = json!(receipt);
        }
    }
    Ok(result)
}

pub(crate) async fn prepare_write_proof(
    runtime: &Path,
    directory: &Path,
    output: &Path,
) -> Result<Value> {
    let observed = ReadOnlyClient::open(runtime, directory).await?;
    let state = &observed.state;
    if let Some(managed) = &state.managed {
        managed.require_active()?;
    }
    if !state.registered {
        return Err(not_registered());
    }
    write_proof::require_support(&observed.status.capabilities)?;
    let lineage = observed
        .status
        .write_lineage
        .as_ref()
        .filter(|lineage| lineage.valid())
        .ok_or_else(write_proof::unsupported)?;
    let producer = observed.producer().await?.ok_or_else(reconcile)?;
    let unconfirmed = || {
        Error::new(
            "WRITE_PROOF_NO_RECEIPT",
            "the latest local write has no retained receipt",
        )
    };
    let (sequence, sha256, receipt) = if let Some(pending) = &state.pending {
        if state.matches_confirmed(&producer) {
            return Err(unconfirmed());
        }
        (
            pending.sequence,
            &pending.sha256,
            state.pending_receipt(&producer)?,
        )
    } else {
        if !state.matches_confirmed(&producer) {
            return Err(reconcile());
        }
        let confirmed = state.confirmed.as_ref().ok_or_else(unconfirmed)?;
        (confirmed.sequence, &confirmed.sha256, &confirmed.receipt)
    };
    let proof = WriteProof {
        format_version: "1".into(),
        instance_id: state.instance_id.clone(),
        lineage: lineage.clone(),
        published_commit: producer.cut.published_commit,
        producer_id: state.producer_id.clone(),
        key: state.key(),
        sequence,
        request_sha256: sha256.clone(),
        receipt: receipt.clone(),
    };
    proof.validate()?;
    observed.verify_session(runtime, directory)?;
    let document = serde_json::to_value(proof).map_err(|_| http::protocol())?;
    ResultFile::write_json_outside(
        output,
        &document,
        &[observed.files.folder(), &observed.runtime.folder],
    )
    .map_err(|_| {
        Error::new(
            "WRITE_PROOF_DESTINATION",
            "select a new path outside the runtime and client directories",
        )
    })?;
    Ok(document)
}

#[derive(Deserialize, Serialize)]
pub(crate) struct CheckReport {
    #[serde(flatten)]
    cut: ReadCut,
    #[serde(flatten)]
    observation: Observation,
}

pub(crate) async fn check_transaction(
    runtime: &Path,
    directory: &Path,
    file: &Path,
    report: Option<&ReportSelector>,
) -> Result<CheckReport> {
    let observed = ReadOnlyClient::open(runtime, directory).await?;
    let state = &observed.state;
    if let Some(managed) = &state.managed {
        managed.require_active()?;
    }
    if !state.registered {
        return Err(not_registered());
    }
    if state.pending.is_some() {
        return Err(Error::new(
            "PENDING_REQUEST",
            "inspect or recover the pending request before checking a new batch",
        ));
    }
    if observed.status.lifecycle != "ready" {
        return Err(Error::new(
            "NOT_READY",
            "the engine is not ready to admit writes",
        ));
    }
    let capability = if state.key().is_some() {
        SLOT_CAPABILITY
    } else {
        CAPABILITY
    };
    if !observed
        .status
        .capabilities
        .iter()
        .any(|name| name == capability)
    {
        return Err(Error::new(
            "TRANSACTION_CHECK_UNSUPPORTED",
            "the running daemon cannot check direct transactions",
        ));
    }
    if report.is_some()
        && !observed
            .status
            .capabilities
            .iter()
            .any(|name| name == REPORT_CAPABILITY)
    {
        return Err(Error::new(
            "TRANSACTION_CHECK_UNSUPPORTED",
            "the running daemon cannot check transaction impact on saved reports",
        ));
    }
    let producer = observed.producer().await?.ok_or_else(reconcile)?;
    if !state.matches_confirmed(&producer) {
        return Err(reconcile());
    }
    let expected = ReadCut {
        instance_id: state.instance_id.clone(),
        run_id: observed.client.run_id.clone(),
        published_commit: producer.cut.published_commit,
    };
    let candidate = prepare(state, file, &observed.client.run_id)?;
    let mut proposal = super::transaction_check_wire(&expected, candidate.wire(state));
    if let Some(report) = report {
        proposal["report_impact"] = json!(report);
    }
    if proposal.to_string().len() > BODY_LIMIT {
        return Err(Error::new(
            "TRANSACTION_CHECK_LIMIT",
            "the checked request exceeds the request limit",
        ));
    }
    let result: CheckReport = observed
        .client
        .checked_post("/api/v1/transactions/check", &proposal)
        .await?;
    let check = &result.observation;
    if result.cut != expected
        || check.producer_id != state.producer_id
        || check.key != state.key()
        || check.sequence != candidate.sequence
        || check.request_sha256 != candidate.sha256
        || check.state != CheckState::WouldCommit
        || check.receipt_commit.is_some()
        || check.operation_count != DecimalU64::new(candidate.request.operations.len() as u64)
        || check.changed_key_count > check.operation_count
        || !check.matches_report(report)
    {
        return Err(http::protocol());
    }
    observed.verify_session(runtime, directory)?;
    Ok(result)
}
