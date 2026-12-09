use crate::{
    api::decode,
    client_submit::{Client, input_bytes, is_digest, open_private_directory, read_session},
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Result, Value,
    durable::{
        CommitReceipt, DecimalU64, Id, RollingClock, RollingClockStatus, SourceControl,
        SourceControlAction,
    },
};
use serde::{Deserialize, Serialize};
use std::path::Path;

mod batch_check;
mod batch_submission;
mod key_inspection;
pub(crate) use batch_check::check_source_batch;
pub(crate) use batch_submission::{prepare_source_batch, submit_source_batch};
pub(crate) use key_inspection::inspect_source_key;

#[derive(Deserialize)]
struct Workspace {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    lifecycle: String,
    authority_epoch: Option<Id>,
    capabilities: Vec<String>,
}

impl Workspace {
    fn supports(&self, capability: &str) -> bool {
        self.api_major == 1
            && self
                .capabilities
                .iter()
                .any(|offered| offered == capability)
    }
}

async fn open_workspace(runtime_path: &Path) -> Result<(Client, Workspace)> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let workspace: Workspace = client.checked_get("/api/v1/status").await?;
    Ok((client, workspace))
}

#[derive(Deserialize, Serialize)]
struct Clock {
    watermark: Option<Value>,
    complete: bool,
}

#[derive(Deserialize, Serialize)]
struct PartitionPosition {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    partition: u32,
    epoch: DecimalU64,
    high_water: DecimalU64,
    partition_ended: bool,
    partition_watermark: Option<Value>,
    clock: Clock,
    control_sequence: DecimalU64,
    latest_control_sha256: Option<String>,
    latest_control_receipt: Option<CommitReceipt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rolling_clock: Option<RollingClockStatus>,
}

#[derive(Serialize)]
pub(crate) struct PartitionReport {
    source_id: Id,
    #[serde(flatten)]
    position: PartitionPosition,
}

pub(crate) async fn status(
    runtime_path: &Path,
    source_id: Id,
    partition: u32,
) -> Result<PartitionReport> {
    let (client, workspace) = open_workspace(runtime_path).await?;
    if !workspace.supports("source_watermarks") {
        return Err(Error::new(
            "SOURCE_CONTROL_UNAVAILABLE",
            "this daemon does not support source watermarks",
        ));
    }
    let position = checked_partition(&client, &workspace, &source_id, partition).await?;
    Ok(PartitionReport {
        source_id,
        position,
    })
}

pub(crate) async fn prepare_control(
    runtime_path: &Path,
    source_id: Id,
    partition: u32,
    action: SourceControlAction,
) -> Result<SourceControl> {
    let (client, workspace) = open_workspace(runtime_path).await?;
    if workspace.lifecycle != "ready" || !workspace.supports("source_watermarks") {
        return Err(Error::new(
            "SOURCE_CONTROL_UNAVAILABLE",
            "preparing source control needs a ready workspace with watermark support",
        ));
    }
    let position = checked_partition(&client, &workspace, &source_id, partition).await?;
    if position.partition_ended {
        return Err(Error::new(
            "SOURCE_PARTITION_ENDED",
            "source partition has ended",
        ));
    }
    if let (
        SourceControlAction::AdvanceWatermark {
            watermark: Value::TimestampUtc(Some(next)),
        },
        Some(Value::TimestampUtc(Some(current))),
    ) = (&action, &position.partition_watermark)
        && next < current
    {
        return Err(Error::new(
            "WATERMARK_REGRESSION",
            "partition watermark cannot move backwards",
        ));
    }
    let sequence = position
        .control_sequence
        .get()
        .checked_add(1)
        .ok_or_else(|| {
            Error::new(
                "SOURCE_CONTROL_LIMIT",
                "the partition has exhausted its control sequence",
            )
        })?;
    Ok(SourceControl {
        source_id,
        epoch: position.epoch,
        partition,
        sequence: DecimalU64::new(sequence),
        expected_offset: position.high_water,
        action,
    })
}

async fn checked_partition(
    client: &Client,
    workspace: &Workspace,
    source_id: &Id,
    partition: u32,
) -> Result<PartitionPosition> {
    let route = format!(
        "/api/v1/sources/{}/partitions/{partition}",
        source_id.as_str()
    );
    let position: PartitionPosition = client.checked_get_large(&route).await?;
    let watermark = |value: &Option<Value>| {
        value
            .as_ref()
            .is_none_or(|time| matches!(time, Value::TimestampUtc(Some(_))))
    };
    let latest_valid = match (
        &position.latest_control_sha256,
        &position.latest_control_receipt,
    ) {
        (None, None) => {
            position.control_sequence.get() == 0
                && position.partition_watermark.is_none()
                && !position.partition_ended
        }
        (Some(digest), Some(receipt)) => valid_latest(
            position.control_sequence,
            digest,
            receipt,
            position.published_commit,
        ),
        _ => false,
    };
    let rolling_valid = position.rolling_clock.as_ref().is_none_or(|rolling| {
        matches!(rolling.time, Value::TimestampUtc(Some(_)))
            && valid_latest(
                rolling.sequence,
                &rolling.latest_request_sha256,
                &rolling.latest_receipt,
                position.published_commit,
            )
    });
    if position.instance_id != workspace.instance_id
        || position.published_commit < workspace.published_commit
        || position.partition != partition
        || position.epoch.get() == 0
        || position.high_water > position.published_commit
        || (position.clock.complete && !position.partition_ended)
        || !watermark(&position.partition_watermark)
        || !watermark(&position.clock.watermark)
        || !latest_valid
        || !rolling_valid
    {
        return Err(Error::new(
            "SOURCE_STATUS_PROTOCOL",
            "the daemon returned an inconsistent source partition",
        ));
    }
    Ok(position)
}

fn valid_latest(
    sequence: DecimalU64,
    digest: &str,
    receipt: &CommitReceipt,
    cut: DecimalU64,
) -> bool {
    sequence.get() > 0 && is_digest(digest) && receipt.commit >= sequence && receipt.commit <= cut
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ControlReport {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    source_id: Id,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition: Option<u32>,
    sequence: DecimalU64,
    outcome: String,
    commit_id: DecimalU64,
    replayed_receipt: bool,
    receipt: CommitReceipt,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Command {
    Control(SourceControl),
    Clock(RollingClock),
}

struct CommandScope<'a> {
    source_id: &'a Id,
    sequence: DecimalU64,
    partition: Option<u32>,
    route: &'static str,
    capability: &'static str,
    label: &'static str,
    unavailable: &'static str,
    unknown_outcome: &'static str,
}

impl Command {
    fn scope(&self) -> CommandScope<'_> {
        match self {
            Self::Control(request) => CommandScope {
                source_id: &request.source_id,
                sequence: request.sequence,
                partition: Some(request.partition),
                route: "/api/v1/source-controls",
                capability: "source_watermarks",
                label: "source control",
                unavailable: "SOURCE_CONTROL_UNAVAILABLE",
                unknown_outcome: "SOURCE_CONTROL_OUTCOME_UNKNOWN",
            },
            Self::Clock(request) => CommandScope {
                source_id: &request.source_id,
                sequence: request.sequence,
                partition: None,
                route: "/api/v1/source-clocks",
                capability: "rolling_windows",
                label: "rolling clock",
                unavailable: "SOURCE_CLOCK_UNAVAILABLE",
                unknown_outcome: "SOURCE_CLOCK_OUTCOME_UNKNOWN",
            },
        }
    }
}

pub(crate) async fn control(runtime_path: &Path, request_path: &Path) -> Result<ControlReport> {
    let input = input_bytes(request_path, BODY_LIMIT)?;
    submit(runtime_path, Command::Control(decode(&input)?)).await
}

pub(crate) async fn clock(runtime_path: &Path, request_path: &Path) -> Result<ControlReport> {
    let input = input_bytes(request_path, BODY_LIMIT)?;
    submit(runtime_path, Command::Clock(decode(&input)?)).await
}

async fn submit(runtime_path: &Path, request: Command) -> Result<ControlReport> {
    let scope = request.scope();
    let (mut client, workspace) = open_workspace(runtime_path).await?;
    if workspace.lifecycle != "ready" || !workspace.supports(scope.capability) {
        return Err(Error::new(
            scope.unavailable,
            format!(
                "{} needs a write-ready workspace with {} enabled",
                scope.label, scope.capability
            ),
        ));
    }
    client.write_epoch = workspace.authority_epoch;
    let outcome_unknown = || {
        Error::new(
            scope.unknown_outcome,
            format!(
                "{} outcome is unknown; reconnect and rerun the exact request file",
                scope.label
            ),
        )
    };
    let reply: ControlReport =
        client
            .checked_post(scope.route, &request)
            .await
            .map_err(|error| {
                if matches!(
                    error.code.as_str(),
                    "CLIENT_NETWORK" | "CLIENT_PROTOCOL" | "OUTCOME_UNKNOWN"
                ) {
                    outcome_unknown()
                } else {
                    error
                }
            })?;
    if reply.instance_id != workspace.instance_id
        || reply.published_commit < workspace.published_commit
        || &reply.source_id != scope.source_id
        || reply.partition != scope.partition
        || reply.sequence != scope.sequence
        || reply.outcome != "committed"
        || reply.commit_id != reply.receipt.commit
        || reply.commit_id.get() == 0
        || reply.commit_id > reply.published_commit
        || (!reply.replayed_receipt && reply.commit_id <= workspace.published_commit)
    {
        return Err(outcome_unknown());
    }
    Ok(reply)
}
