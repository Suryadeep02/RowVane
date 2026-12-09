use crate::client_submit::{Client, open_private_directory, read_session};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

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

pub(crate) async fn read(runtime_path: &Path, require_ready: bool) -> Result<Status> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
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
    status.ready = status.lifecycle == Availability::Ready
        && status.view_build.is_none()
        && status
            .delivery_gateway
            .as_ref()
            .is_none_or(|gateway| gateway.health == Availability::Ready);
    if require_ready && !status.ready {
        return Err(Error::new(
            "WORKSPACE_NOT_READY",
            "the workspace cannot currently admit writes",
        ));
    }
    Ok(status)
}
