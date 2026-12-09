use super::{
    Client, ProducerStatus, State, Status, files::ClientFiles, http, not_registered, prepare,
    reconcile, same_live_session,
};
use crate::{
    api::{
        ReadCut,
        transaction_check::{CAPABILITY, CheckState, Observation},
    },
    gateway::GatewayDirectory,
    transport::BODY_LIMIT,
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
    let producer = observed.producer().await?;
    let mut pending_receipt = None;
    let outcome = match (state.registered, &producer) {
        (false, None) => "registration_unconfirmed",
        (false, Some(producer)) if state.matches_confirmed(producer) => "producer_present",
        (true, Some(producer)) if state.pending.is_some() => {
            if state.matches_confirmed(producer) {
                "pending_unconfirmed"
            } else {
                pending_receipt = Some(state.pending_receipt(producer)?);
                "pending_committed"
            }
        }
        (true, Some(producer)) if state.matches_confirmed(producer) => "synchronized",
        _ => return Err(reconcile()),
    };
    observed.verify_session(runtime, directory)?;
    Ok(json!({
        "state":outcome, "instance_id":state.instance_id, "run_id":observed.client.run_id,
        "published_commit":producer.as_ref().map_or(observed.status.cut.published_commit, |producer| producer.cut.published_commit),
        "producer_id":state.producer_id, "authority_epoch":state.authority_epoch, "lifecycle":observed.status.lifecycle,
        "confirmed":state.confirmed,
        "pending":state.pending.as_ref().map(|pending| json!({
            "sequence":pending.sequence, "request_sha256":pending.sha256, "receipt":pending_receipt,
        })),
    }))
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
) -> Result<CheckReport> {
    let observed = ReadOnlyClient::open(runtime, directory).await?;
    let state = &observed.state;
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
    if !observed
        .status
        .capabilities
        .iter()
        .any(|capability| capability == CAPABILITY)
    {
        return Err(Error::new(
            "TRANSACTION_CHECK_UNSUPPORTED",
            "the running daemon cannot check direct transactions",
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
    let proposal = json!({"expected":expected,"request":candidate.wire(&state.producer_id)});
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
        || check.sequence != candidate.sequence
        || check.request_sha256 != candidate.sha256
        || check.state != CheckState::WouldCommit
        || check.receipt_commit.is_some()
        || check.operation_count != DecimalU64::new(candidate.request.operations.len() as u64)
        || check.changed_key_count > check.operation_count
    {
        return Err(http::protocol());
    }
    observed.verify_session(runtime, directory)?;
    Ok(result)
}
