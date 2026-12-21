use crate::{
    api::{CHECKPOINT_UNKNOWN, ReadCut},
    checkpoint_profile,
    client_submit::{
        Client, check_runtime_path, is_digest, open_private_directory, read_session,
        read_session_if_present, same_live_session,
    },
    gateway::GatewayDirectory,
    gateway::{MAX_DECISIONS, Receipt},
    watch_output,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::BTreeSet, ffi::OsStr, path::Path, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};

#[derive(Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Status {
    pub(crate) api_major: u16,
    pub(crate) instance_id: Id,
    run_id: Id,
    pub(crate) published_commit: DecimalU64,
    lifecycle: Availability,
    #[serde(skip_deserializing)]
    ready: bool,
    #[serde(skip_deserializing)]
    readable: bool,
    checkpoint: Checkpoint,
    replayed_frames: DecimalU64,
    view_build: Option<ViewOperation>,
    usage: Usage,
    limits: Limits,
    pub(crate) capabilities: Vec<String>,
    #[serde(skip_serializing)]
    authority_epoch: Option<Id>,
    #[serde(default, deserialize_with = "present_lineage", skip_serializing)]
    pub(crate) write_lineage: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivery_gateway: Option<Gateway>,
}

// An absent field can belong to an older daemon; an explicit null is malformed lineage.
pub(crate) fn present_lineage<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct Checkpoint {
    cut: DecimalU64,
    generation: DecimalU64,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct ViewOperation {
    operation_id: Id,
    #[serde(skip_serializing_if = "Option::is_none")]
    view_id: Option<Id>,
    #[serde(skip_serializing_if = "Option::is_none")]
    table_id: Option<Id>,
    phase: String,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct Usage {
    registered_producers: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_state_bytes: Option<DecimalU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_wal_bytes: Option<DecimalU64>,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct Limits {
    producer_slots: usize,
    request_bytes: usize,
    max_batch_ops: DecimalU64,
    max_state_bytes: DecimalU64,
    max_staged_bytes: DecimalU64,
    max_wal_bytes: DecimalU64,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct Gateway {
    producer_id: Id,
    health: Availability,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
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
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<checkpoint_profile::Profile>,
}

#[derive(Default)]
pub(crate) struct StatusFence {
    pub(crate) instance: Option<Id>,
    pub(crate) minimum_commit: Option<DecimalU64>,
}

impl StatusFence {
    fn check_instance(&self, selected: &Id) -> Result<()> {
        if self
            .instance
            .as_ref()
            .is_some_and(|instance| instance != selected)
        {
            return Err(Error::new(
                "WORKSPACE_INSTANCE_MISMATCH",
                "the running workspace has a different instance ID",
            ));
        }
        Ok(())
    }

    fn reached(&self, commit: DecimalU64) -> bool {
        self.minimum_commit.is_none_or(|minimum| commit >= minimum)
    }

    pub(crate) fn check(&self, selected: &Id, commit: DecimalU64) -> Result<()> {
        self.check_instance(selected)?;
        if !self.reached(commit) {
            return Err(Error::new(
                "WORKSPACE_COMMIT_BEFORE_MINIMUM",
                "the published workspace commit is below the requested minimum",
            ));
        }
        Ok(())
    }

    pub(crate) fn is_fenced(&self) -> bool {
        self.instance.is_some() || self.minimum_commit.is_some()
    }
}

pub(crate) async fn read(
    runtime_path: &Path,
    require_ready: bool,
    fence: &StatusFence,
) -> Result<Status> {
    let (_, status) = connect(runtime_path).await?;
    fence.check(&status.instance_id, status.published_commit)?;
    if require_ready && !status.ready {
        return Err(not_ready());
    }
    Ok(status)
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ReviewInventory {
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

#[derive(Deserialize, Serialize)]
struct RemoteReview<T> {
    #[serde(flatten)]
    cut: ReadCut,
    #[serde(skip_serializing)]
    authority_epoch: Option<Id>,
    #[serde(flatten)]
    report: T,
}

#[derive(Serialize)]
pub(crate) struct WorkspaceReview<T> {
    authority_epoch: Id,
    #[serde(flatten)]
    observation: RemoteReview<T>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ReviewDetails {
    review: usize,
    submission_id: Id,
    new_request_sha256: String,
    state: ReviewState,
    replacement: Option<ReplacementKey>,
    delivery: Option<RetainedDelivery>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ReviewState {
    NotSubmitted,
    DeliveryRetained,
    Superseded,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct ReplacementKey {
    slot: DecimalU64,
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    sha256: String,
}

#[derive(Deserialize, Serialize)]
struct RetainedDelivery {
    #[serde(flatten)]
    identity: ReplacementKey,
    state: DeliveryStatus,
    engine_sequence: Option<DecimalU64>,
    receipt: Option<Receipt>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum DeliveryStatus {
    Accepted,
    Assigned,
    EngineCommitted,
    EngineRejected,
    Acknowledged,
}

pub(crate) async fn list_reapplications(
    runtime_path: &Path,
) -> Result<WorkspaceReview<ReviewInventory>> {
    let checked: WorkspaceReview<ReviewInventory> =
        read_reapplication(runtime_path, "/api/v1/workspace/reapplications", false).await?;
    checked.observation.report.validate()?;
    Ok(checked)
}

pub(crate) async fn inspect_reapplication(
    runtime_path: &Path,
    number: &OsStr,
) -> Result<WorkspaceReview<ReviewDetails>> {
    let number = number
        .to_str()
        .and_then(|number| {
            number.parse::<usize>().ok().filter(|review| {
                (1..=MAX_DECISIONS).contains(review) && review.to_string() == number
            })
        })
        .ok_or_else(|| {
            Error::new(
                "REAPPLICATION_REVIEW_NUMBER",
                "provide a review number between 1 and 32",
            )
        })?;
    let route = format!("/api/v1/workspace/reapplications/{number}");
    let checked: WorkspaceReview<ReviewDetails> =
        read_reapplication(runtime_path, &route, true).await?;
    checked
        .observation
        .report
        .validate(number, checked.observation.cut.published_commit)?;
    Ok(checked)
}

async fn read_reapplication<T: DeserializeOwned>(
    runtime_path: &Path,
    route: &str,
    require_reply_epoch: bool,
) -> Result<WorkspaceReview<T>> {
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
    if require_reply_epoch
        && !status
            .capabilities
            .iter()
            .any(|capability| capability == "reviewed_reapplication_outcomes")
    {
        return Err(Error::new(
            "WORKSPACE_REAPPLICATION_INSPECTION_UNSUPPORTED",
            "use a daemon that supports reviewed delivery inspection",
        ));
    }
    let observation: RemoteReview<T> = client.checked_get(route).await?;
    if observation.cut.instance_id != status.instance_id
        || observation.cut.run_id != status.run_id
        || observation.cut.published_commit < status.published_commit
        || (require_reply_epoch && observation.authority_epoch.as_ref() != Some(&authority_epoch))
    {
        return Err(invalid_review_reply());
    }
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed while reading reviewed requests",
        ));
    }
    Ok(WorkspaceReview {
        authority_epoch,
        observation,
    })
}

impl ReviewInventory {
    fn validate(&self) -> Result<()> {
        let mut seen = BTreeSet::new();
        if self.reapplications.len() > MAX_DECISIONS
            || !self.reapplications.iter().all(|entry| {
                (1..=MAX_DECISIONS).contains(&entry.review)
                    && seen.insert(entry.review)
                    && is_digest(&entry.new_request_sha256)
            })
        {
            return Err(invalid_review_reply());
        }
        Ok(())
    }
}

impl ReviewDetails {
    fn validate(&self, review: usize, commit: DecimalU64) -> Result<()> {
        if self.review != review || !is_digest(&self.new_request_sha256) {
            return Err(invalid_review_reply());
        }
        let valid_replacement = |key: &ReplacementKey| {
            key.submission_id != self.submission_id
                && key.sha256 == self.new_request_sha256
                && (1..=u32::MAX as u64).contains(&key.slot.get())
                && key.generation.get() != 0
                && key.sequence.get() != 0
        };
        match (&self.state, &self.replacement, &self.delivery) {
            (ReviewState::NotSubmitted, None, None) => Ok(()),
            (ReviewState::Superseded, Some(key), None) if valid_replacement(key) => Ok(()),
            (ReviewState::DeliveryRetained, Some(key), Some(delivery))
                if valid_replacement(key)
                    && key == &delivery.identity
                    && delivery.valid(commit) =>
            {
                Ok(())
            }
            _ => Err(invalid_review_reply()),
        }
    }
}

impl RetainedDelivery {
    fn valid(&self, commit: DecimalU64) -> bool {
        let assigned = self
            .engine_sequence
            .is_some_and(|sequence| sequence.get() != 0);
        match (&self.state, &self.receipt) {
            (DeliveryStatus::Accepted, None) => self.engine_sequence.is_none(),
            (DeliveryStatus::Assigned, None) => assigned,
            (
                DeliveryStatus::EngineCommitted | DeliveryStatus::Acknowledged,
                Some(Receipt::Committed(receipt)),
            ) => {
                assigned
                    && receipt.commit.get() != 0
                    && receipt.commit <= commit
                    && receipt.changed_key_count <= receipt.operation_count
            }
            (
                DeliveryStatus::EngineRejected | DeliveryStatus::Acknowledged,
                Some(Receipt::Rejected { code }),
            ) => {
                assigned
                    && !code.is_empty()
                    && code.len() <= 64
                    && code.bytes().all(|byte| {
                        byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                    })
            }
            _ => false,
        }
    }
}

fn invalid_review_reply() -> Error {
    Error::new("CLIENT_PROTOCOL", "invalid reviewed reapplication response")
}

#[derive(Clone, Copy)]
pub(crate) enum WaitFor {
    Read,
    Write,
}

impl WaitFor {
    fn reached(self, status: &Status) -> Result<bool> {
        match self {
            Self::Read => Ok(status.readable),
            Self::Write if status.healthy() => Ok(status.ready),
            Self::Write => Err(not_ready()),
        }
    }

    fn timeout(self) -> Error {
        match self {
            Self::Read => Error::new(
                "WORKSPACE_READABLE_TIMEOUT",
                "the workspace did not reach a readable cut before the deadline",
            ),
            Self::Write => Error::new(
                "WORKSPACE_READY_TIMEOUT",
                "the workspace did not become ready before the deadline",
            ),
        }
    }
}

pub(crate) async fn wait_status(
    runtime_path: &Path,
    wait: Duration,
    target: WaitFor,
    fence: &StatusFence,
) -> Result<Status> {
    let runtime = open_private_directory(runtime_path)?;
    let (_, status) = wait_for_session(runtime_path, &runtime, wait, target, fence).await?;
    Ok(status)
}

pub(crate) async fn wait_for_session(
    runtime_path: &Path,
    runtime: &GatewayDirectory,
    wait: Duration,
    target: WaitFor,
    fence: &StatusFence,
) -> Result<(Client, Status)> {
    wait_for_session_checked(runtime_path, runtime, wait, target, fence, |_| Ok(())).await
}

pub(crate) async fn wait_for_session_checked(
    runtime_path: &Path,
    runtime: &GatewayDirectory,
    wait: Duration,
    target: WaitFor,
    fence: &StatusFence,
    mut inspect: impl FnMut(&Status) -> Result<()>,
) -> Result<(Client, Status)> {
    let deadline = Instant::now()
        .checked_add(wait)
        .ok_or_else(|| Error::new("INVALID_WAIT", "the requested readiness wait is too long"))?;
    timeout_at(deadline, async {
        let mut observed = None;
        loop {
            if let Some((client, status)) = observe_session(runtime_path, runtime).await? {
                fence.check_instance(&status.instance_id)?;
                inspect(&status)?;
                if observed.as_ref().is_some_and(|(instance, commit)| {
                    status.instance_id != *instance || status.published_commit < *commit
                }) {
                    return Err(Error::new(
                        "WORKSPACE_CHANGED",
                        "the workspace changed instance or moved to an earlier commit while waiting",
                    ));
                }
                if target.reached(&status)? && fence.reached(status.published_commit) {
                    if Instant::now() >= deadline {
                        return Err(target.timeout());
                    }
                    return Ok((client, status));
                }
                observed = Some((status.instance_id, status.published_commit));
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| target.timeout())?
}

async fn observe_session(
    runtime_path: &Path,
    runtime: &GatewayDirectory,
) -> Result<Option<(Client, Status)>> {
    check_runtime_path(runtime_path, runtime)?;
    let Some(session) = read_session_if_present(runtime)? else {
        return Ok(None);
    };
    let client = Client::new(session)?;
    let received = checked_status(&client).await;
    if !same_live_session(runtime_path, runtime, &client)? {
        return Ok(None);
    }
    match received {
        Ok(status) => Ok(Some((client, status))),
        Err(error) if matches!(error.code.as_str(), "NOT_READY" | "CLIENT_NETWORK") => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) struct WatchOptions {
    pub(crate) fence: StatusFence,
    pub(crate) wait: Option<Duration>,
    pub(crate) interval: Duration,
    pub(crate) count: Option<u64>,
}

pub(crate) async fn watch(runtime_path: &Path, options: WatchOptions) -> Result<()> {
    tokio::select! {
        result = follow(runtime_path, options) => result,
        () = watch_output::wait_for_close() => Ok(()),
    }
}

async fn follow(runtime_path: &Path, options: WatchOptions) -> Result<()> {
    let runtime = open_private_directory(runtime_path)?;
    let (_, mut previous) = if let Some(wait) = options.wait {
        wait_for_session(runtime_path, &runtime, wait, WaitFor::Read, &options.fence).await?
    } else {
        connect_current(runtime_path, &runtime).await?
    };
    options
        .fence
        .check(&previous.instance_id, previous.published_commit)?;
    if !watch_output::write_frame(&previous)? {
        return Ok(());
    }
    let mut count = 1;
    while options.count != Some(count) {
        sleep(options.interval).await;
        let Some((_, status)) = observe_session(runtime_path, &runtime).await? else {
            continue;
        };
        status.check_successor(&previous)?;
        if status != previous {
            if !watch_output::write_frame(&status)? {
                return Ok(());
            }
            previous = status;
            count += 1;
        }
    }
    Ok(())
}

impl Status {
    fn check_successor(&self, previous: &Self) -> Result<()> {
        if self.instance_id != previous.instance_id {
            return Err(Error::new(
                "WORKSPACE_INSTANCE_MISMATCH",
                "the running workspace has a different instance ID",
            ));
        }
        let wal_shrank = self.checkpoint.generation == previous.checkpoint.generation
            && self
                .usage
                .active_wal_bytes
                .zip(previous.usage.active_wal_bytes)
                .is_some_and(|(current, prior)| current < prior);
        if self.published_commit < previous.published_commit
            || self.checkpoint.cut < previous.checkpoint.cut
            || self.checkpoint.generation < previous.checkpoint.generation
            || wal_shrank
        {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "the running workspace moved behind a reported commit or journal cut",
            ));
        }
        Ok(())
    }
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

pub(crate) async fn checkpoint(
    runtime_path: &Path,
    include_profile: bool,
) -> Result<CheckpointReceipt> {
    let (mut client, status) = connect(runtime_path).await?;
    if status.lifecycle != Availability::Ready || status.view_build.is_some() {
        return Err(Error::new(
            "CHECKPOINT_UNAVAILABLE",
            "the workspace cannot currently checkpoint",
        ));
    }
    if include_profile {
        require_checkpoint_profile(&status)?;
    }
    client.write_epoch = status.authority_epoch;
    let mut receipt: CheckpointReceipt = client
        .checked_long_post(
            checkpoint_profile::ROUTE,
            &checkpoint_profile::Request { include_profile },
        )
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
        || include_profile
            && receipt.profile.as_ref().is_none_or(|profile| {
                !profile.valid()
                    || profile.trigger != checkpoint_profile::Trigger::Manual
                    || profile.cut != receipt.cut
                    || profile.generation != receipt.generation
                    || profile.already_current != receipt.already_current
            })
    {
        return Err(checkpoint_unknown());
    }
    if !include_profile {
        receipt.profile = None;
    }
    Ok(receipt)
}

pub(crate) async fn read_checkpoint_profile(
    runtime_path: &Path,
) -> Result<checkpoint_profile::Observation> {
    let runtime = open_private_directory(runtime_path)?;
    let (client, status) = connect_current(runtime_path, &runtime).await?;
    require_checkpoint_profile(&status)?;
    let observation: checkpoint_profile::Observation =
        client.checked_get(checkpoint_profile::ROUTE).await?;
    if observation.instance_id != status.instance_id
        || observation.run_id != status.run_id
        || observation.published_commit.get() < status.published_commit.get()
        || !same_live_session(runtime_path, &runtime, &client)?
    {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed while reading the checkpoint profile",
        ));
    }
    let current = &observation.checkpoint;
    if current.cut.get() < status.checkpoint.cut.get()
        || current.cut.get() > observation.published_commit.get()
        || current.generation.get() == 0
        || current.generation.get() < status.checkpoint.generation.get()
        || observation.profile.as_ref().is_some_and(|profile| {
            !profile.valid()
                || profile.cut.get() > current.cut.get()
                || profile.generation.get() > current.generation.get()
        })
    {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "the daemon returned an inconsistent checkpoint profile",
        ));
    }
    Ok(observation)
}

fn require_checkpoint_profile(status: &Status) -> Result<()> {
    if !status
        .capabilities
        .iter()
        .any(|name| name == checkpoint_profile::CAPABILITY)
    {
        return Err(Error::new(
            "CHECKPOINT_PROFILE_UNAVAILABLE",
            "the daemon does not support checkpoint profiles",
        ));
    }
    Ok(())
}

fn checkpoint_unknown() -> Error {
    Error::new(
        "CHECKPOINT_OUTCOME_UNKNOWN",
        "checkpoint outcome is unknown; check the live checkpoint cut and generation before retrying",
    )
}

async fn connect(runtime_path: &Path) -> Result<(Client, Status)> {
    let runtime = open_private_directory(runtime_path)?;
    connect_current(runtime_path, &runtime).await
}

async fn connect_current(
    runtime_path: &Path,
    runtime: &GatewayDirectory,
) -> Result<(Client, Status)> {
    let client = Client::new(read_session(runtime)?)?;
    let status = checked_status(&client).await?;
    if !same_live_session(runtime_path, runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed during the status check",
        ));
    }
    Ok((client, status))
}

async fn checked_status(client: &Client) -> Result<Status> {
    let mut status: Status = client.checked_get("/api/v1/status").await?;
    let gateway_enabled = status
        .capabilities
        .iter()
        .any(|name| name == "delivery_gateway");
    let capacity = status
        .capabilities
        .iter()
        .any(|name| name == "workspace_capacity");
    if status.api_major != 1
        || status.checkpoint.cut.get() > status.published_commit.get()
        || gateway_enabled != status.delivery_gateway.is_some()
        || (capacity
            && (status
                .usage
                .estimated_state_bytes
                .is_none_or(|value| value.get() == 0)
                || status
                    .usage
                    .active_wal_bytes
                    .is_none_or(|value| value.get() == 0)
                || status.limits.max_state_bytes.get() == 0
                || status.checkpoint.generation.get() == 0))
    {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "invalid live status response",
        ));
    }
    status.ready = status.healthy() && status.view_build.is_none();
    // The status route answers from a published root once recovery has made it readable.
    status.readable = true;
    Ok(status)
}
