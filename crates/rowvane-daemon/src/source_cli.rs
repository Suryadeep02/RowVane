use crate::{
    api::decode,
    client_submit::{Client, input_bytes, is_digest, open_private_directory, read_session},
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Result, Value,
    durable::{CommitReceipt, DecimalU64, Id, SourceControl},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Deserialize)]
struct Workspace {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    lifecycle: String,
    authority_epoch: Option<Id>,
    capabilities: Vec<String>,
}

async fn open_workspace(runtime_path: &Path) -> Result<(Client, Workspace)> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let workspace: Workspace = client.checked_get("/api/v1/status").await?;
    if workspace.api_major != 1
        || !workspace
            .capabilities
            .iter()
            .any(|capability| capability == "source_watermarks")
    {
        return Err(Error::new(
            "SOURCE_CONTROL_UNAVAILABLE",
            "this daemon does not support source watermarks",
        ));
    }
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
        (Some(digest), Some(receipt)) => {
            position.control_sequence.get() > 0
                && is_digest(digest)
                && receipt.commit >= position.control_sequence
                && receipt.commit <= position.published_commit
        }
        _ => false,
    };
    if position.instance_id != workspace.instance_id
        || position.published_commit < workspace.published_commit
        || position.partition != partition
        || position.epoch.get() == 0
        || position.high_water > position.published_commit
        || (position.clock.complete && !position.partition_ended)
        || !watermark(&position.partition_watermark)
        || !watermark(&position.clock.watermark)
        || !latest_valid
    {
        return Err(Error::new(
            "SOURCE_STATUS_PROTOCOL",
            "the daemon returned an inconsistent source partition",
        ));
    }
    Ok(PartitionReport {
        source_id,
        position,
    })
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ControlReport {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    source_id: Id,
    partition: u32,
    sequence: DecimalU64,
    outcome: String,
    commit_id: DecimalU64,
    replayed_receipt: bool,
    receipt: CommitReceipt,
}

pub(crate) async fn control(runtime_path: &Path, request_path: &Path) -> Result<ControlReport> {
    let input = input_bytes(request_path, BODY_LIMIT)?;
    let request: SourceControl = decode(&input)?;
    let (mut client, workspace) = open_workspace(runtime_path).await?;
    if workspace.lifecycle != "ready" {
        return Err(Error::new(
            "SOURCE_CONTROL_UNAVAILABLE",
            "source control needs a write-ready workspace",
        ));
    }
    client.write_epoch = workspace.authority_epoch;
    let reply: ControlReport = client
        .checked_post("/api/v1/source-controls", &request)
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
        || reply.source_id != request.source_id
        || reply.partition != request.partition
        || reply.sequence != request.sequence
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

fn outcome_unknown() -> Error {
    Error::new(
        "SOURCE_CONTROL_OUTCOME_UNKNOWN",
        "source control outcome is unknown; reconnect and rerun the exact request file",
    )
}
