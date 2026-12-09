use crate::{
    api::{CHECKPOINT_UNKNOWN, ReadCut},
    client_submit::{
        Client, check_runtime_path, is_digest, open_private_directory, read_session,
        read_session_if_present, same_live_session,
    },
    gateway::MAX_DECISIONS,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};

#[derive(Deserialize, Serialize)]
pub(crate) struct Status {
    api_major: u16,
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    lifecycle: Availability,
    #[serde(skip_deserializing)]
    ready: bool,
    checkpoint: Checkpoint,
    replayed_frames: DecimalU64,
    view_build: Option<ViewOperation>,
    usage: Usage,
    limits: Limits,
    capabilities: Vec<String>,
    #[serde(skip_serializing)]
    authority_epoch: Option<Id>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivery_gateway: Option<Gateway>,
}

#[derive(Deserialize, Serialize)]
struct Checkpoint {
    cut: DecimalU64,
    generation: DecimalU64,
}

#[derive(Deserialize, Serialize)]
struct ViewOperation {
    operation_id: Id,
    #[serde(skip_serializing_if = "Option::is_none")]
    view_id: Option<Id>,
    #[serde(skip_serializing_if = "Option::is_none")]
    table_id: Option<Id>,
    phase: String,
}

#[derive(Deserialize, Serialize)]
struct Usage {
    registered_producers: usize,
}

#[derive(Deserialize, Serialize)]
struct Limits {
    producer_slots: usize,
    request_bytes: usize,
    max_batch_ops: DecimalU64,
    max_state_bytes: DecimalU64,
    max_staged_bytes: DecimalU64,
    max_wal_bytes: DecimalU64,
}

#[derive(Deserialize, Serialize)]
struct Gateway {
    producer_id: Id,
    health: Availability,
}

#[derive(Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Availability {
    Ready,
    Faulted,
    ReconciliationRequired,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct CheckpointReceipt {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    outcome: String,
    cut: DecimalU64,
    generation: DecimalU64,
    bytes: DecimalU64,
    already_current: bool,
}

pub(crate) async fn read(runtime_path: &Path, require_ready: bool) -> Result<Status> {
    let (_, status) = connect(runtime_path).await?;
    if require_ready && !status.ready {
        return Err(not_ready());
    }
    Ok(status)
}

#[derive(Deserialize, Serialize)]
struct ReviewInventory {
    #[serde(flatten)]
    cut: ReadCut,
    reapplications: Vec<ReviewedRequest>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReviewedRequest {
    review: usize,
    submission_id: Id,
    new_request_sha256: String,
    submitted: bool,
}

#[derive(Serialize)]
pub(crate) struct WorkspaceReapplications {
    authority_epoch: Id,
    #[serde(flatten)]
    inventory: ReviewInventory,
}

pub(crate) async fn list_reapplications(runtime_path: &Path) -> Result<WorkspaceReapplications> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status = checked_status(&client).await?;
    let authority_epoch = status
        .authority_epoch
        .filter(|_| {
            status.lifecycle == Availability::Ready
                && status
                    .delivery_gateway
                    .as_ref()
                    .is_some_and(|gateway| gateway.health == Availability::Ready)
                && status
                    .capabilities
                    .iter()
                    .any(|capability| capability == "reviewed_reapplication")
        })
        .ok_or_else(|| {
            Error::new(
                "WORKSPACE_REAPPLICATION_UNAVAILABLE",
                "use a running released workspace with a healthy delivery gateway",
            )
        })?;
    let inventory: ReviewInventory = client
        .checked_get("/api/v1/workspace/reapplications")
        .await?;
    inventory.validate(&status.instance_id, &status.run_id, status.published_commit)?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed while listing reviewed requests",
        ));
    }
    Ok(WorkspaceReapplications {
        authority_epoch,
        inventory,
    })
}

impl ReviewInventory {
    fn validate(&self, instance: &Id, run: &Id, minimum_commit: DecimalU64) -> Result<()> {
        let mut seen = BTreeSet::new();
        if &self.cut.instance_id != instance
            || &self.cut.run_id != run
            || self.cut.published_commit < minimum_commit
            || self.reapplications.len() > MAX_DECISIONS
            || !self.reapplications.iter().all(|entry| {
                (1..=MAX_DECISIONS).contains(&entry.review)
                    && seen.insert(entry.review)
                    && is_digest(&entry.new_request_sha256)
            })
        {
            return Err(Error::new(
                "CLIENT_PROTOCOL",
                "invalid reviewed reapplication inventory",
            ));
        }
        Ok(())
    }
}

pub(crate) async fn wait_ready(runtime_path: &Path, wait: Duration) -> Result<Status> {
    let deadline = Instant::now()
        .checked_add(wait)
        .ok_or_else(|| Error::new("INVALID_WAIT", "the requested readiness wait is too long"))?;
    let runtime = open_private_directory(runtime_path)?;
    timeout_at(deadline, async {
        let mut observed = None;
        loop {
            check_runtime_path(runtime_path, &runtime)?;
            if let Some(session) = read_session_if_present(&runtime)? {
                let client = Client::new(session)?;
                match checked_status(&client).await {
                    Ok(status) => {
                        if observed.as_ref().is_some_and(|(instance, commit)| {
                            status.instance_id != *instance || status.published_commit < *commit
                        }) {
                            return Err(Error::new(
                                "WORKSPACE_CHANGED",
                                "the workspace changed instance or moved to an earlier commit while waiting",
                            ));
                        }
                        if same_live_session(runtime_path, &runtime, &client)? {
                            if !status.healthy() {
                                return Err(not_ready());
                            }
                            if status.ready {
                                if Instant::now() >= deadline {
                                    return Err(ready_timeout());
                                }
                                return Ok(status);
                            }
                        }
                        observed = Some((status.instance_id, status.published_commit));
                    }
                    Err(error) if matches!(error.code.as_str(), "NOT_READY" | "CLIENT_NETWORK") => {}
                    Err(error) if error.code == "UNAUTHORIZED"
                        && !same_live_session(runtime_path, &runtime, &client)? => {}
                    Err(error) => return Err(error),
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| ready_timeout())?
}

fn ready_timeout() -> Error {
    Error::new(
        "WORKSPACE_READY_TIMEOUT",
        "the workspace did not become ready before the deadline",
    )
}

fn not_ready() -> Error {
    Error::new(
        "WORKSPACE_NOT_READY",
        "the workspace cannot currently admit writes",
    )
}

impl Status {
    fn healthy(&self) -> bool {
        self.lifecycle == Availability::Ready
            && self
                .delivery_gateway
                .as_ref()
                .is_none_or(|gateway| gateway.health == Availability::Ready)
    }
}

pub(crate) async fn checkpoint(runtime_path: &Path) -> Result<CheckpointReceipt> {
    let (mut client, status) = connect(runtime_path).await?;
    if status.lifecycle != Availability::Ready || status.view_build.is_some() {
        return Err(Error::new(
            "CHECKPOINT_UNAVAILABLE",
            "the workspace cannot currently checkpoint",
        ));
    }
    client.write_epoch = status.authority_epoch;
    let receipt: CheckpointReceipt = client
        .checked_long_post("/api/v1/admin/checkpoints", &serde_json::json!({}))
        .await
        .map_err(|error| match error.code.as_str() {
            "CLIENT_NETWORK" | "CLIENT_PROTOCOL" => checkpoint_unknown(),
            "OUTCOME_UNKNOWN" => Error::new("OUTCOME_UNKNOWN", CHECKPOINT_UNKNOWN),
            _ => error,
        })?;
    let unchanged_generation = receipt.generation == status.checkpoint.generation;
    if receipt.instance_id != status.instance_id
        || receipt.run_id != status.run_id
        || receipt.outcome != "completed"
        || receipt.cut != receipt.published_commit
        || receipt.cut.get() < status.published_commit.get()
        || receipt.generation.get() < status.checkpoint.generation.get()
        || receipt.bytes.get() == 0
        || unchanged_generation != (receipt.cut == status.checkpoint.cut)
        || (unchanged_generation && !receipt.already_current)
    {
        return Err(checkpoint_unknown());
    }
    Ok(receipt)
}

fn checkpoint_unknown() -> Error {
    Error::new(
        "CHECKPOINT_OUTCOME_UNKNOWN",
        "checkpoint outcome is unknown; check the live checkpoint cut and generation before retrying",
    )
}

async fn connect(runtime_path: &Path) -> Result<(Client, Status)> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status = checked_status(&client).await?;
    Ok((client, status))
}

async fn checked_status(client: &Client) -> Result<Status> {
    let mut status: Status = client.checked_get("/api/v1/status").await?;
    let gateway_enabled = status
        .capabilities
        .iter()
        .any(|name| name == "delivery_gateway");
    if status.api_major != 1
        || status.checkpoint.cut.get() > status.published_commit.get()
        || gateway_enabled != status.delivery_gateway.is_some()
    {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "invalid live status response",
        ));
    }
    status.ready = status.healthy() && status.view_build.is_none();
    Ok(status)
}
