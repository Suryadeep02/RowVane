use crate::events::{Cursor, Events};
use hyper::{Method, StatusCode, body::Bytes};
use rowvane_core::{
    Column, Error, Identifier, Row,
    bag::Relation,
    canonical,
    database::Mutation,
    durable::{
        DecimalU64, DurableReceipt, Id, MAX_PRODUCERS, RegistrationDefinition, Request,
        TableDefinition,
    },
    sql,
    storage::{CheckpointOutcome, CommitOutcome, EngineStore, StoreLifecycle},
};
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser::SerializeSeq};
use serde_json::{Value, json};
use std::{io, sync::Arc, thread};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};

pub(crate) const LARGE_REPLY_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const CHECKPOINT_UNKNOWN: &str =
    "recover the engine before checking checkpoint publication";

pub(crate) enum Route {
    Status,
    Ready,
    Catalog,
    Validate,
    CreateTable,
    RegisterView,
    RegisterProducer,
    Submit,
    RequestFingerprint,
    ProducerStatus(Id),
    Plan(Id),
    Snapshot(Id),
    Checkpoint,
    Diagnostics,
}

impl Route {
    pub(crate) fn parse(method: &Method, path: &str) -> Option<Self> {
        Some(match (method, path) {
            (&Method::GET, "/api/v1/status") => Self::Status,
            (&Method::GET, "/api/v1/ready") => Self::Ready,
            (&Method::GET, "/api/v1/catalog") => Self::Catalog,
            (&Method::POST, "/api/v1/queries/validate") => Self::Validate,
            (&Method::POST, "/api/v1/catalog/tables") => Self::CreateTable,
            (&Method::POST, "/api/v1/catalog/views") => Self::RegisterView,
            (&Method::POST, "/api/v1/producers") => Self::RegisterProducer,
            (&Method::POST, "/api/v1/transactions") => Self::Submit,
            (&Method::POST, "/api/v1/transactions/fingerprint") => Self::RequestFingerprint,
            (&Method::POST, "/api/v1/admin/checkpoints") => Self::Checkpoint,
            (&Method::POST, "/api/v1/diagnostics/export") => Self::Diagnostics,
            (&Method::GET, path) => {
                if let Some(id) = path
                    .strip_prefix("/api/v1/producers/")
                    .and_then(|s| s.strip_suffix("/status"))
                {
                    Self::ProducerStatus(Id::new(id).ok()?)
                } else {
                    let (id, action) = path.strip_prefix("/api/v1/views/")?.split_once('/')?;
                    let id = Id::new(id).ok()?;
                    match action {
                        "plan" => Self::Plan(id),
                        "snapshot" => Self::Snapshot(id),
                        _ => return None,
                    }
                }
            }
            _ => return None,
        })
    }

    pub(crate) fn unanswered(&self) -> Option<fn() -> Reply> {
        match self {
            Self::CreateTable | Self::RegisterView | Self::RegisterProducer | Self::Submit => {
                Some(outcome_unknown)
            }
            Self::Checkpoint => Some(checkpoint_outcome_unknown),
            _ => None,
        }
    }

    fn event_kind(&self) -> &'static str {
        match self {
            Self::CreateTable => "table_created",
            Self::RegisterView => "view_registered",
            Self::RegisterProducer => "producer_registered",
            _ => "data_committed",
        }
    }

    pub(crate) fn large_reply(&self) -> bool {
        matches!(
            self,
            Self::Catalog | Self::Validate | Self::Plan(_) | Self::Snapshot(_)
        )
    }
}

pub(crate) enum Reply {
    Json(StatusCode, Value),
    Encoded(Vec<u8>),
}

impl Reply {
    pub(crate) fn ok(value: Value) -> Self {
        Self::Json(StatusCode::OK, value)
    }
    pub(crate) fn error(status: StatusCode, code: &str, message: &str, retryable: bool) -> Self {
        Self::Json(
            status,
            json!({"error": {"code": code, "message": message, "retryable": retryable}}),
        )
    }
    pub(crate) fn into_parts(self, id: u64) -> (StatusCode, Vec<u8>) {
        match self {
            Self::Encoded(bytes) => (StatusCode::OK, bytes),
            Self::Json(status, mut value) => {
                value["request_id"] = json!(id.to_string());
                (status, serde_json::to_vec(&value).expect("JSON value"))
            }
        }
    }
}

#[derive(Serialize)]
struct Published<'a> {
    instance_id: &'a Id,
    published_commit: DecimalU64,
    run_id: &'a str,
    request_id: String,
}

#[derive(Serialize)]
struct PublishedReply<'a, T> {
    #[serde(flatten)]
    published: Published<'a>,
    #[serde(flatten)]
    body: T,
}

struct LimitedOutput(Vec<u8>);
impl io::Write for LimitedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > LARGE_REPLY_BYTES.saturating_sub(self.0.len()) {
            return Err(io::Error::other("reply too large"));
        }
        if bytes.len() > self.0.capacity() - self.0.len() {
            let cap = self
                .0
                .capacity()
                .saturating_mul(2)
                .clamp(1024, LARGE_REPLY_BYTES);
            let target = cap.max(self.0.len() + bytes.len());
            self.0
                .try_reserve_exact(target - self.0.len())
                .map_err(io::Error::other)?;
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn published(store: &EngineStore, run: &str, id: u64, body: impl Serialize) -> Reply {
    let mut output = LimitedOutput(Vec::new());
    let document = PublishedReply {
        published: Published {
            instance_id: store.instance_id(),
            published_commit: DecimalU64::new(store.published_commit()),
            run_id: run,
            request_id: id.to_string(),
        },
        body,
    };
    match serde_json::to_writer(&mut output, &document) {
        Ok(()) => Reply::Encoded(output.0),
        Err(_) => Reply::error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "RESPONSE_LIMIT",
            "complete API response exceeds its bound",
            false,
        ),
    }
}

pub(crate) struct Envelope {
    pub(crate) id: u64,
    pub(crate) route: Route,
    pub(crate) body: Bytes,
    pub(crate) body_budget: Option<OwnedSemaphorePermit>,
    pub(crate) reply_budget: Option<OwnedSemaphorePermit>,
    pub(crate) reply: oneshot::Sender<(Reply, Option<OwnedSemaphorePermit>)>,
}

pub(crate) enum Startup {
    Recovering,
    Open(Arc<Events>),
    Failed(Error),
}

pub(crate) struct EngineTask {
    pub(crate) commands: mpsc::Sender<Envelope>,
    pub(crate) startup: watch::Receiver<Startup>,
    pub(crate) thread: thread::JoinHandle<()>,
}

pub(crate) fn start(
    open: impl FnOnce() -> rowvane_core::Result<EngineStore> + Send + 'static,
    run_id: String,
) -> io::Result<EngineTask> {
    let (startup, watcher) = watch::channel(Startup::Recovering);
    let (tx, mut rx) = mpsc::channel::<Envelope>(32);
    let owner = thread::Builder::new()
        .name("rowvane-engine".into())
        .spawn(move || {
            let mut store = match open() {
                Ok(store) => store,
                Err(error) => {
                    startup.send_replace(Startup::Failed(error));
                    return;
                }
            };
            store.set_commit_summaries(true);
            let events = Arc::new(Events::new(
                store.published_commit(),
                run_id,
                store.instance_id().clone(),
            ));
            startup.send_replace(Startup::Open(Arc::clone(&events)));
            while let Some(Envelope {
                id,
                route,
                body,
                body_budget,
                reply_budget,
                reply,
            }) = rx.blocking_recv()
            {
                // A waiter can disappear after admission. The engine still resolves the command.
                let before = store.published_commit();
                let kind = route.event_kind();
                let result = execute(&mut store, &events, id, route, &body);
                if before != store.published_commit() {
                    let trace = store.take_commit_summary().map(|summary| (id, summary));
                    events.publish(store.published_commit(), kind, trace);
                }
                drop(body);
                drop(body_budget);
                let _ = reply.send((result, reply_budget));
            }
        })?;
    Ok(EngineTask {
        commands: tx,
        startup: watcher,
        thread: owner,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TableInput {
    table_id: Id,
    definition: TableDefinition,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewInput {
    view_id: Id,
    name: Identifier,
    sql: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProducerInput {
    producer_id: Id,
    definition: RegistrationDefinition,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransactionInput {
    producer_id: Id,
    sequence: DecimalU64,
    expected_commit: Option<DecimalU64>,
    mutations: Vec<Mutation>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SqlInput {
    sql: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    let parsed = std::str::from_utf8(body)
        .ok()
        .and_then(|s| canonical::parse_json(s).ok());
    parsed
        .and_then(|v| serde_json::from_value(v).ok())
        .ok_or_else(|| {
            Error::new(
                "INVALID_BODY",
                "request does not match the typed JSON schema",
            )
        })
}

fn lifecycle(store: &EngineStore) -> &'static str {
    match store.lifecycle() {
        StoreLifecycle::Ready => "ready",
        StoreLifecycle::Faulted => "faulted",
        StoreLifecycle::ReconciliationRequired => "reconciliation_required",
    }
}

fn execute(store: &mut EngineStore, events: &Events, id: u64, route: Route, body: &[u8]) -> Reply {
    execute_inner(store, events, id, route, body).unwrap_or_else(engine_error)
}

fn execute_inner(
    store: &mut EngineStore,
    events: &Events,
    id: u64,
    route: Route,
    body: &[u8],
) -> Result<Reply, Error> {
    let run = events.run_id();
    Ok(match route {
        Route::Ready if store.lifecycle() != StoreLifecycle::Ready => Reply::error(
            StatusCode::SERVICE_UNAVAILABLE,
            "NOT_READY",
            "engine cannot admit writes",
            false,
        ),
        Route::Ready => published(store, run, id, json!({"ready":true})),
        Route::Status => {
            let generation = store.checkpoint_generation();
            let options = store.options();
            published(
                store,
                run,
                id,
                json!({
                    "api_major":1,
                    "lifecycle":lifecycle(store),
                    "capabilities":["typed_json","durable_receipts","bounded_snapshot","ndjson_events","request_fingerprint","live_commit_trace"],
                    "event_cursor":events.cursor(store.published_commit()),
                    "limits":{
                        "request_bytes":1_048_576,
                        "max_batch_ops": options.limits.max_batch_ops.to_string(),
                        "max_state_bytes": options.limits.max_state_bytes.to_string(),
                        "max_staged_bytes": options.limits.max_staged_bytes.to_string(),
                        "max_wal_bytes": options.max_wal_bytes.to_string(),
                        "producer_slots": MAX_PRODUCERS,
                    },
                    "usage":{"registered_producers":store.producer_count()},
                    "checkpoint":{"cut": generation.checkpoint.commit, "generation":generation.wal.generation},
                    "replayed_frames":store.recovery_report().replayed_frames.to_string(),
                }),
            )
        }
        Route::Diagnostics => {
            if !body.is_empty() {
                let _: Empty = decode(body)?;
            }
            let recovery = store.recovery_report();
            published(
                store,
                run,
                id,
                json!({
                    "lifecycle":lifecycle(store),
                    "recovery":{"replayed_frames":recovery.replayed_frames.to_string(),"repaired_tail_bytes":recovery.repaired_tail_bytes.to_string()},
                }),
            )
        }
        Route::Catalog => {
            #[derive(Serialize)]
            struct Catalog<'a> {
                operations: Vec<&'a rowvane_core::durable::Transition>,
            }
            published(
                store,
                run,
                id,
                Catalog {
                    operations: store.catalog_operations().collect(),
                },
            )
        }
        Route::Validate => {
            let input: SqlInput = decode(body)?;
            let plan = sql::bind(&input.sql, store.database().catalog())?;
            #[derive(Serialize)]
            struct Plan {
                plan: sql::Plan,
            }
            published(store, run, id, Plan { plan })
        }
        Route::Plan(view_id) => {
            #[derive(Serialize)]
            struct Plan<'a> {
                plan: &'a sql::Plan,
                view_id: Id,
                generation: DecimalU64,
            }
            let plan = store.database().view_plan(view_id.as_str())?;
            published(
                store,
                run,
                id,
                Plan {
                    plan,
                    view_id,
                    generation: DecimalU64::new(1),
                },
            )
        }
        Route::Snapshot(view_id) => {
            let snapshot = store.database().snapshot_ref(view_id.as_str())?;
            if snapshot.result.rows().len() > 10_000 {
                Reply::error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "SNAPSHOT_LIMIT",
                    "complete result exceeds the snapshot row bound",
                    false,
                )
            } else {
                published(
                    store,
                    run,
                    id,
                    SnapshotDocument {
                        view_id: snapshot.view_id,
                        generation: DecimalU64::new(snapshot.generation),
                        columns: snapshot.columns,
                        rows: SnapshotRows(snapshot.result),
                        event_cursor: events.cursor(snapshot.commit),
                    },
                )
            }
        }
        Route::ProducerStatus(producer_id) => {
            let info = store.producer_status(&producer_id)?;
            published(
                store,
                run,
                id,
                json!({
                    "producer_id":producer_id,"high_water_sequence":info.high_water_sequence.to_string(),
                    "latest_request_sha256":info.latest_request_sha256,"latest_receipt":info.latest_receipt,
                }),
            )
        }
        Route::CreateTable => {
            let input: TableInput = decode(body)?;
            let before = store.published_commit();
            let result = store.create_table(input.table_id.clone(), input.definition);
            committed(
                store,
                run,
                id,
                before,
                result,
                json!({"table_id":input.table_id}),
            )
        }
        Route::RegisterView => {
            let input: ViewInput = decode(body)?;
            let before = store.published_commit();
            let result = store.register_view(input.view_id.clone(), input.name, input.sql);
            committed(
                store,
                run,
                id,
                before,
                result,
                json!({"view_id":input.view_id}),
            )
        }
        Route::RegisterProducer => {
            let input: ProducerInput = decode(body)?;
            let before = store.published_commit();
            let result = store.register_producer(input.producer_id.clone(), input.definition);
            committed(
                store,
                run,
                id,
                before,
                result,
                json!({"producer_id":input.producer_id}),
            )
        }
        Route::Submit | Route::RequestFingerprint => {
            let TransactionInput {
                producer_id,
                sequence,
                expected_commit,
                mutations,
            } = decode(body)?;
            let request = Request {
                expected_commit,
                operations: mutations,
            };
            if matches!(route, Route::RequestFingerprint) {
                return Ok(published(
                    store,
                    run,
                    id,
                    json!({
                        "producer_id":producer_id,
                        "sequence":sequence,
                        "request_encoding":"1",
                        "request_sha256":rowvane_core::durable::request_sha256(&request)?,
                    }),
                ));
            }
            let before = store.published_commit();
            let result = store.submit(&producer_id, sequence.get(), request);
            committed(
                store,
                run,
                id,
                before,
                result,
                json!({"producer_id":producer_id,"sequence":sequence}),
            )
        }
        Route::Checkpoint => {
            if !body.is_empty() {
                let _: Empty = decode(body)?;
            }
            match store.checkpoint() {
                CheckpointOutcome::Completed(report) => published(
                    store,
                    run,
                    id,
                    json!({
                        "outcome":"completed","cut":report.cut.to_string(),"generation":report.generation.to_string(),
                        "bytes":report.bytes.to_string(),"already_current":report.already_current,
                    }),
                ),
                CheckpointOutcome::Rejected(e) => engine_error(e),
                CheckpointOutcome::Unknown(_) => checkpoint_outcome_unknown(),
            }
        }
    })
}

#[derive(Serialize)]
struct SnapshotDocument<'a> {
    view_id: &'a str,
    generation: DecimalU64,
    columns: &'a [Column],
    rows: SnapshotRows<'a>,
    event_cursor: Cursor<'a>,
}

struct SnapshotRows<'a>(&'a Relation);

impl Serialize for SnapshotRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct BagRow<'a> {
            values: &'a Row,
            multiplicity: String,
        }
        let mut seq = serializer.serialize_seq(Some(self.0.rows().len()))?;
        for (values, multiplicity) in self.0.rows() {
            seq.serialize_element(&BagRow {
                values,
                multiplicity: multiplicity.to_string(),
            })?;
        }
        seq.end()
    }
}

fn committed(
    store: &EngineStore,
    run: &str,
    id: u64,
    before: u64,
    outcome: CommitOutcome,
    mut fields: Value,
) -> Reply {
    match outcome {
        CommitOutcome::Committed(receipt) => {
            fields["commit_id"] = json!(receipt.commit().to_string());
            fields["replayed_receipt"] = json!(before == store.published_commit());
            fields["outcome"] = json!("committed");
            if let DurableReceipt::Data(data) = receipt {
                fields["receipt"] = json!(data);
            }
            published(store, run, id, fields)
        }
        CommitOutcome::Rejected(e) => engine_error(e),
        CommitOutcome::Unknown(_) => outcome_unknown(),
    }
}

fn outcome_unknown() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "OUTCOME_UNKNOWN",
        "consult the producer status or retry the exact same request",
        true,
    )
}

fn checkpoint_outcome_unknown() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "OUTCOME_UNKNOWN",
        CHECKPOINT_UNKNOWN,
        false,
    )
}

fn engine_error(e: Error) -> Reply {
    let (status, message, retryable) = match e.code.as_str() {
        "UNKNOWN_VIEW" | "UNKNOWN_PRODUCER" | "UNKNOWN_TABLE" => (
            StatusCode::NOT_FOUND,
            "the requested object was not found",
            false,
        ),
        "SEQUENCE_GAP"
        | "SEQUENCE_EXPIRED"
        | "IDEMPOTENCY_CONFLICT"
        | "CATALOG_CONFLICT"
        | "PRODUCER_CONFLICT"
        | "CONFLICT" => (
            StatusCode::CONFLICT,
            "the request conflicts with the published state",
            false,
        ),
        "RESTORE_RECONCILIATION_REQUIRED" => (
            StatusCode::CONFLICT,
            "the restored engine requires reconciliation before writes",
            false,
        ),
        "WRITER_FAULTED" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "the engine requires recovery",
            false,
        ),
        "CHECKPOINT_MAINTENANCE_FAILED" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "recover the engine before retrying this request",
            false,
        ),
        "DISK_BUDGET_EXCEEDED" => (
            StatusCode::INSUFFICIENT_STORAGE,
            "check local storage capacity before retrying this request",
            false,
        ),
        "PRODUCER_LIMIT" => (
            StatusCode::CONFLICT,
            "all producer slots are allocated",
            false,
        ),
        "OUTCOME_UNKNOWN" => return outcome_unknown(),
        "STORAGE_IO" | "INVARIANT_VIOLATION" => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "the engine could not complete the request",
            false,
        ),
        "INVALID_BODY" => (
            StatusCode::BAD_REQUEST,
            "request does not match the typed JSON schema",
            false,
        ),
        _ => (
            StatusCode::BAD_REQUEST,
            "the engine refused the request",
            false,
        ),
    };
    let mut reply = Reply::error(status, &e.code, message, retryable);
    if let (Reply::Json(_, body), Some(span)) = (&mut reply, e.details) {
        body["error"]["details"] = json!(span);
    }
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    use rowvane_core::storage::{CommitPoint, StoreOptions};
    use std::{fs, path::PathBuf, sync::mpsc as channel, time::Duration};

    struct Root(PathBuf);
    impl Root {
        fn new() -> Self {
            let path = std::env::temp_dir().join(crate::session::random_id().unwrap());
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn saturated_mailbox_refuses_extra_commands_and_dropped_waiter_does_not_cancel() {
        let root = Root::new();
        let data = root.0.join("data");
        let instance = Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap();
        let mut store = EngineStore::initialize(&data, instance, StoreOptions::default()).unwrap();
        let (inside, entered) = channel::sync_channel(1);
        let (release, blocked) = channel::sync_channel(1);
        store.set_observer(move |point, _| {
            if point == CommitPoint::Prepared {
                inside.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        });
        let EngineTask {
            commands: mailbox,
            thread: owner,
            ..
        } = start(
            move || Ok(store),
            "0187e247-5ce6-4301-b08e-bfe6009d1804".into(),
        )
        .unwrap();
        let (reply, response) = oneshot::channel();
        let producer = "3cb75afa-9b8f-44be-9b80-4a4384978a5a";
        mailbox
            .try_send(Envelope {
                route: Route::RegisterProducer,
                id: 0,
                body: Bytes::from(
                    json!({"producer_id":producer,"definition":{"label":"owned"}}).to_string(),
                ),
                body_budget: None,
                reply_budget: None,
                reply,
            })
            .unwrap();
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(response);
        let status = |id| {
            let (reply, response) = oneshot::channel();
            (
                mailbox.try_send(Envelope {
                    route: Route::Status,
                    id,
                    body: Bytes::new(),
                    body_budget: None,
                    reply_budget: None,
                    reply,
                }),
                response,
            )
        };
        let mut last = None;
        for id in 1..=32 {
            let (result, response) = status(id);
            result.unwrap();
            last = Some(response);
        }
        assert!(matches!(
            status(33).0,
            Err(mpsc::error::TrySendError::Full(_))
        ));
        release.send(()).unwrap();
        let (reply, _) = last.unwrap().blocking_recv().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&reply.into_parts(32).1).unwrap()["published_commit"],
            "1"
        );
        drop(mailbox);
        owner.join().unwrap();
        let store = EngineStore::open(&data, StoreOptions::default()).unwrap();
        assert_eq!(store.published_commit(), 1);
        assert_eq!(
            store
                .producer_status(&Id::new(producer).unwrap())
                .unwrap()
                .high_water_sequence,
            0
        );
    }
    #[test]
    fn whole_snapshot_rejects_an_oversized_result_without_a_partial_bag() {
        use rowvane_core::Value as Cell;
        let root = Root::new();
        let instance = Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap();
        let mut store =
            EngineStore::initialize(root.0.join("data"), instance, StoreOptions::default())
                .unwrap();
        let table = Id::new("b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90").unwrap();
        let key = Id::new("6ed74b65-c495-401e-aa0d-cedd65b103b6").unwrap();
        let view = Id::new("2d6f549d-f544-43bb-85a3-0cafbf928bb8").unwrap();
        let producer = Id::new("3cb75afa-9b8f-44be-9b80-4a4384978a5a").unwrap();
        let definition=serde_json::from_value(json!({"name":"items","primary_key_column_id":key,"columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]})).unwrap();
        assert!(matches!(
            store.create_table(table.clone(), definition),
            CommitOutcome::Committed(_)
        ));
        assert!(matches!(
            store.register_view(
                view.clone(),
                Identifier::new("all_items", false).unwrap(),
                "SELECT id FROM items".into()
            ),
            CommitOutcome::Committed(_)
        ));
        assert!(matches!(
            store.register_producer(
                producer.clone(),
                RegistrationDefinition {
                    label: "fixture".into()
                }
            ),
            CommitOutcome::Committed(_)
        ));
        for seq in 1..=10 {
            let lo = (seq as i64 - 1) * 1000;
            let operations = (lo..lo + 1000)
                .map(|id| Mutation::Insert {
                    table_id: table.as_str().to_owned(),
                    row: vec![Cell::Int64(Some(id))],
                })
                .collect();
            let result = store.submit(
                &producer,
                seq,
                Request {
                    expected_commit: None,
                    operations,
                },
            );
            assert!(matches!(result, CommitOutcome::Committed(_)), "{result:?}");
        }
        let events = Events::new(
            store.published_commit(),
            "run".into(),
            store.instance_id().clone(),
        );
        let (status, body) =
            execute(&mut store, &events, 0, Route::Snapshot(view.clone()), &[]).into_parts(0);
        assert_eq!(status, StatusCode::OK);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["rows"].as_array().unwrap().len(), 10000);
        let extra = Mutation::Insert {
            table_id: table.as_str().into(),
            row: vec![Cell::Int64(Some(10000))],
        };
        assert!(matches!(
            store.submit(
                &producer,
                11,
                Request {
                    expected_commit: None,
                    operations: vec![extra]
                }
            ),
            CommitOutcome::Committed(_)
        ));
        let (status, body) =
            execute(&mut store, &events, 1, Route::Snapshot(view), &[]).into_parts(1);
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], "SNAPSHOT_LIMIT");
        assert!(body.get("rows").is_none());
    }

    #[test]
    fn transaction_decoder_checks_the_generated_typed_corpus() {
        let mut number = 0xbaf2_3647_c683_e015_u64;
        for seed in 0..64 {
            number = number.wrapping_mul(6364136223846793005).wrapping_add(1);
            let wide = number | (1 << 55);
            let fixture = json!({
                "producer_id":format!("3cb75afa-9b8f-44be-9b80-{seed:012x}"),
                "sequence":wide.to_string(),
                "expected_commit":(wide - 1).to_string(),
                "mutations":[{
                    "op":"insert","table_id":"b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90",
                    "row":[{"type":"int64","value":(number as i64).to_string()}]
                }],
            });
            let encoded = fixture.to_string();
            let decoded = decode::<TransactionInput>(encoded.as_bytes())
                .unwrap_or_else(|error| panic!("seed {seed}: {error}"));
            assert_eq!(decoded.sequence.get(), wide);
            assert_eq!(decoded.expected_commit.unwrap().get(), wide - 1);
            assert!(matches!(
                &decoded.mutations[..],
                [Mutation::Insert { row, .. }]
                    if row == &[rowvane_core::Value::Int64(Some(number as i64))]
            ));

            for (field, value) in [
                ("sequence", json!(wide)),
                ("sequence", json!(format!("0{wide}"))),
                ("sequence", json!(format!("-{wide}"))),
                ("sequence", json!((u64::MAX as u128 + 1).to_string())),
                (
                    "producer_id",
                    json!(format!("3cb75afa-9b8f-34be-9b80-{seed:012x}")),
                ),
                ("unknown", json!(wide.to_string())),
                (
                    "mutations",
                    json!([{"op":"insert","table_id":"fixture","row":[{"type":"int64","value":wide}]}]),
                ),
            ] {
                let mut invalid = fixture.clone();
                invalid[field] = value;
                assert!(
                    decode::<TransactionInput>(invalid.to_string().as_bytes()).is_err(),
                    "seed {seed}, invalid {field}"
                );
            }
            let duplicate = format!("{{\"sequence\":\"{wide}\",{}", &encoded[1..]);
            assert!(
                decode::<TransactionInput>(duplicate.as_bytes()).is_err(),
                "seed {seed}, duplicate"
            );
            let mut deep = fixture;
            deep["sequence"] = (0..33).fold(json!(wide.to_string()), |inner, _| json!([inner]));
            let deep = deep.to_string();
            assert!(
                canonical::parse_json(&deep).is_err(),
                "seed {seed}, depth bound"
            );
            assert!(
                decode::<TransactionInput>(deep.as_bytes()).is_err(),
                "seed {seed}, depth"
            );
        }
    }

    #[test]
    fn whole_snapshot_encoding_accepts_eight_mib_and_refuses_one_byte_more() {
        use rowvane_core::{DataType, Value as Cell, bag::Delta};

        fn row(id: i64, bytes: usize) -> Row {
            vec![Cell::Int64(Some(id)), Cell::Text(Some("x".repeat(bytes)))]
        }

        let root = Root::new();
        let instance = Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap();
        let store = EngineStore::initialize(root.0.join("data"), instance, StoreOptions::default())
            .unwrap();
        let events = Events::new(0, "run".into(), store.instance_id().clone());
        let columns = [
            Column {
                name: Identifier::new("id", false).unwrap(),
                data_type: DataType::Int64,
                nullable: false,
            },
            Column {
                name: Identifier::new("payload", false).unwrap(),
                data_type: DataType::Text,
                nullable: false,
            },
        ];
        let snapshot = |rows: &Relation| {
            published(
                &store,
                "run",
                1,
                SnapshotDocument {
                    view_id: "2d6f549d-f544-43bb-85a3-0cafbf928bb8",
                    generation: DecimalU64::new(1),
                    columns: &columns,
                    rows: SnapshotRows(rows),
                    event_cursor: events.cursor(0),
                },
            )
            .into_parts(1)
        };
        let empty = Relation::default();
        let full_text = 16_384;
        let mut one = Delta::default();
        one.add(row(1000, full_text), 1).unwrap();
        let base_bytes = snapshot(&empty).1.len();
        let row_bytes = snapshot(&empty.apply(&one).unwrap()).1.len() - base_bytes + 1;
        let full_rows = (LARGE_REPLY_BYTES - base_bytes - 1) / row_bytes;
        let mut delta = Delta::default();
        for index in 0..full_rows {
            delta.add(row(1000 + index as i64, full_text), 1).unwrap();
        }
        let without_final = empty.apply(&delta).unwrap();
        let remaining = LARGE_REPLY_BYTES - snapshot(&without_final).1.len();
        let last_text = remaining - (row_bytes - full_text);
        for extra in [0, 1] {
            let mut last = Delta::default();
            last.add(row(9999, last_text + extra), 1).unwrap();
            let result = without_final.apply(&last).unwrap();
            let (status, body) = snapshot(&result);
            let document: Value = serde_json::from_slice(&body).unwrap();
            if extra == 0 {
                assert_eq!(status, StatusCode::OK);
                assert_eq!(body.len(), LARGE_REPLY_BYTES);
                assert_eq!(document["rows"].as_array().unwrap().len(), full_rows + 1);
            } else {
                assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
                assert_eq!(document["error"]["code"], "RESPONSE_LIMIT");
                assert!(document.get("rows").is_none());
            }
        }
    }

    #[test]
    fn a_disk_budget_refusal_preserves_producer_and_has_operator_status() {
        let root = Root::new();
        let data = root.0.join("data");
        let instance = Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap();
        let mut store = EngineStore::initialize(&data, instance, StoreOptions::default()).unwrap();
        let producer = Id::new("3cb75afa-9b8f-44be-9b80-4a4384978a5a").unwrap();
        assert!(matches!(
            store.register_producer(
                producer.clone(),
                RegistrationDefinition {
                    label: "fixture".into()
                }
            ),
            CommitOutcome::Committed(_)
        ));
        drop(store);
        let mut store = EngineStore::open(
            &data,
            StoreOptions {
                minimum_free_bytes: u64::MAX,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let events = Events::new(
            store.published_commit(),
            "run".into(),
            store.instance_id().clone(),
        );
        let body = json!({"producer_id":producer,"sequence":"1","mutations":[]}).to_string();
        let (status, body) =
            execute(&mut store, &events, 0, Route::Submit, body.as_bytes()).into_parts(0);
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
        let problem: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(problem["error"]["code"], "DISK_BUDGET_EXCEEDED");
        assert_eq!(store.published_commit(), 1);
        assert_eq!(
            store
                .producer_status(&producer)
                .unwrap()
                .high_water_sequence,
            0
        );
        let (status, body) = execute(&mut store, &events, 1, Route::Status, &[]).into_parts(1);
        assert_eq!(status, StatusCode::OK);
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["limits"]["producer_slots"], 64);
        assert_eq!(status["usage"]["registered_producers"], 1);
        assert_eq!(
            status["limits"]["max_staged_bytes"],
            store.options().limits.max_staged_bytes.to_string()
        );
        let (status, body) =
            engine_error(Error::new("CHECKPOINT_MAINTENANCE_FAILED", "fixture")).into_parts(2);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let maintenance: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(maintenance["error"]["retryable"], false);
    }
}
