use hyper::StatusCode;
use rowvane_core::storage::{EngineStore, StoreLifecycle};
use serde_json::{Value, json};
use std::{io, thread};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Copy)]
pub(crate) enum Route {
    Status,
    Ready,
}

pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) value: Value,
}

impl Reply {
    pub(crate) fn ok(value: Value) -> Self {
        Self {
            status: StatusCode::OK,
            value,
        }
    }

    pub(crate) fn error(status: StatusCode, code: &str, message: &str, retryable: bool) -> Self {
        Self {
            status,
            value: json!({"error": {"code": code, "message": message, "retryable": retryable}}),
        }
    }
}

pub(crate) struct Envelope {
    pub(crate) route: Route,
    pub(crate) reply: oneshot::Sender<Reply>,
}

pub(crate) fn start(
    store: EngineStore,
    run: String,
) -> io::Result<(mpsc::Sender<Envelope>, thread::JoinHandle<()>)> {
    let (tx, mut rx) = mpsc::channel::<Envelope>(32);
    let owner = thread::Builder::new()
        .name("rowvane-engine".into())
        .spawn(move || {
            while let Some(Envelope { route, reply }) = rx.blocking_recv() {
                let lifecycle = store.lifecycle();
                let lifecycle_name = match lifecycle {
                    StoreLifecycle::Ready => "ready",
                    StoreLifecycle::Faulted => "faulted",
                    StoreLifecycle::ReconciliationRequired => "reconciliation_required",
                };
                let mut result = match route {
                    Route::Ready if lifecycle != StoreLifecycle::Ready => Reply::error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "NOT_READY",
                        "engine cannot admit writes",
                        false,
                    ),
                    Route::Ready => Reply::ok(json!({"ready":true})),
                    Route::Status => Reply::ok(json!({
                        "api_major":1,
                        "lifecycle":lifecycle_name,
                        "capabilities":["typed_json", "durable_receipts"],
                        "replayed_frames":store.recovery_report().replayed_frames.to_string(),
                    })),
                };
                result.value["run_id"] = json!(run);
                result.value["instance_id"] = json!(store.instance_id());
                result.value["published_commit"] = json!(store.published_commit().to_string());
                let _ = reply.send(result);
            }
        })?;
    Ok((tx, owner))
}
