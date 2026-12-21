use crate::catalog_apply::{PublishedRollingClock, SourceInventory, SourceLineage};
use crate::doctor::live::{Lifecycle, Sample, Workspace};
use crate::events::{Cursor, Events};
use crate::gateway::{Gateway, GatewayDirectory, GatewayRoute, GatewayStatus, WorkspaceRestore};
use crate::relationships::Relationship;
use crate::snapshot_export::MAX_EXPORT_BYTES;
use crate::snapshot_leases::{LOOKUP_BYTES, LeaseExport, MAX_PAGE_ROWS, SnapshotLeases};
use crate::source_handoff;
use hyper::{Method, StatusCode, body::Bytes};
use rowvane_core::{
    Column, Error, Identifier, Row,
    bag::Relation,
    canonical,
    database::Mutation,
    durable::{
        AddColumnRequest, CatalogDefinition, DecimalU64, DurableReceipt, DurableState, Id,
        MAX_PRODUCERS, ProducerSlotKey, ProducerSlotRequest, RegistrationDefinition, Request,
        RollingClock, SourceBatch, SourceClock, SourceControl, SourceControlAction,
        SourceDefinition, SourceInventoryEntry, SourceKeyCapacity, SourceRetention,
        TableDefinition, Transition, ViewLifecycleReceipt, ViewLifecycleRequest,
    },
    journal::{MAX_GROUP_FRAMES, MAX_GROUP_PAYLOAD_BYTES},
    sql,
    storage::{
        CheckpointOutcome, CommitOutcome, EngineStore, GroupOrigin, GroupSubmission,
        LifecycleCheck, RecoveryReport, StoreLifecycle, StoreOptions,
    },
};
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser::SerializeSeq};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    io,
    sync::{Arc, Mutex, OnceLock, RwLock},
    thread,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};

pub(crate) mod catalog_dependencies;
pub(crate) mod query_preview;
pub(crate) mod rolling_clock_check;
pub(crate) mod schema_migration_check;
pub(crate) mod source_batch_check;
pub(crate) mod source_control_check;
pub(crate) mod source_enrollment;
pub(crate) mod source_key;
pub(crate) mod table_inspection;
pub(crate) mod transaction_check;

pub(crate) const LARGE_REPLY_BYTES: usize = 8 * 1024 * 1024;
const SNAPSHOT_LEASE_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const MAX_VIEW_PREVIEW: usize = 100;
const VIEW_BUILD_TIME: Duration = Duration::from_secs(30);
const GROUP_COLLECTION_TIME: Duration = Duration::from_millis(2);
pub(crate) const CHECKPOINT_UNKNOWN: &str =
    "recover the engine before checking checkpoint publication";

pub(crate) enum Route {
    Status,
    Ready,
    Catalog,
    CatalogDependencies,
    TableInspection(Id),
    Validate,
    QueryPreview,
    RelationshipCompleteness,
    RelationshipFanout,
    CreateTable,
    RegisterView,
    BuildView,
    ReplaceView,
    AddColumn,
    CheckAddColumn,
    RegisterProducer,
    RegisterSource,
    CheckSourceEnrollment,
    Sources {
        clocks: bool,
        rolling: bool,
        key_capacity: bool,
    },
    CheckSourceProgress,
    CheckSourceProgressDetails,
    SubmitSource,
    CheckSourceBatch,
    CheckTransaction,
    CheckWriteProof,
    ApplySourceControl,
    FinalizeSourcePartition,
    ApplyRollingClock,
    CheckRollingClock,
    CheckSourceControl,
    SourceClocks(Id),
    SourceStatus {
        source_id: Id,
        partition: u32,
    },
    SourceKey(Id),
    SourceKeyCapacityProjection(Id),
    ProducerSlots,
    ProducerSlotLifecycle,
    ProducerSlotSubmit,
    ProducerSlotStatus(ProducerSlotKey),
    Submit,
    RequestFingerprint,
    ProducerStatus(Id),
    Plan(Id),
    Snapshot(Id),
    ViewSummary {
        view: Id,
        preview: usize,
    },
    OpenSnapshot(Id),
    OpenReportSnapshots,
    SnapshotPage {
        handle: Id,
        cursor: Id,
    },
    SnapshotLookup(Id),
    ReleaseSnapshot(Id),
    Gateway(GatewayRoute),
    Checkpoint,
    CheckpointProfile,
    WriterPressure,
    SourceWriterPressure,
    Diagnostics,
}

pub(crate) enum CatalogRequest {
    View(ViewLifecycleRequest),
    AddColumn(AddColumnRequest),
}

impl Route {
    pub(crate) fn catalog_request(&self, body: &[u8]) -> Result<Option<CatalogRequest>, Reply> {
        match self {
            Self::BuildView => decode(body)
                .map(ViewLifecycleRequest::Build)
                .map(CatalogRequest::View)
                .map(Some)
                .map_err(engine_error),
            Self::ReplaceView => decode(body)
                .map(ViewLifecycleRequest::Replace)
                .map(CatalogRequest::View)
                .map(Some)
                .map_err(engine_error),
            Self::AddColumn => decode(body)
                .map(CatalogRequest::AddColumn)
                .map(Some)
                .map_err(engine_error),
            _ => Ok(None),
        }
    }

    pub(crate) fn parse(method: &Method, path: &str) -> Option<Self> {
        if let Some(route) = GatewayRoute::parse(method, path) {
            return Some(Self::Gateway(route));
        }
        Some(match (method, path) {
            (&Method::GET, "/api/v1/status") => Self::Status,
            (&Method::GET, "/api/v1/ready") => Self::Ready,
            (&Method::GET, "/api/v1/catalog") => Self::Catalog,
            (&Method::POST, catalog_dependencies::ROUTE) => Self::CatalogDependencies,
            (&Method::POST, "/api/v1/queries/validate") => Self::Validate,
            (&Method::POST, "/api/v1/queries/preview") => Self::QueryPreview,
            (&Method::POST, "/api/v1/relationships/check") => Self::RelationshipCompleteness,
            (&Method::POST, "/api/v1/relationships/check?fanout=yes") => Self::RelationshipFanout,
            (&Method::POST, "/api/v1/catalog/tables") => Self::CreateTable,
            (&Method::POST, "/api/v1/catalog/views") => Self::RegisterView,
            (&Method::POST, "/api/v1/catalog/view-builds") => Self::BuildView,
            (&Method::POST, "/api/v1/catalog/view-replacements") => Self::ReplaceView,
            (&Method::POST, "/api/v1/catalog/migrations") => Self::AddColumn,
            (&Method::POST, schema_migration_check::ROUTE) => Self::CheckAddColumn,
            (&Method::POST, "/api/v1/producers") => Self::RegisterProducer,
            (&Method::GET, "/api/v1/sources") => Self::Sources {
                clocks: false,
                rolling: false,
                key_capacity: false,
            },
            (&Method::GET, "/api/v1/sources?key-capacity=yes") => Self::Sources {
                clocks: false,
                rolling: false,
                key_capacity: true,
            },
            (&Method::GET, source_handoff::CLOCK_INVENTORY) => Self::Sources {
                clocks: true,
                rolling: false,
                key_capacity: false,
            },
            (&Method::GET, source_handoff::ROLLING_INVENTORY) => Self::Sources {
                clocks: true,
                rolling: true,
                key_capacity: false,
            },
            (&Method::POST, "/api/v1/source-progress/check") => Self::CheckSourceProgress,
            (&Method::POST, source_handoff::DETAILS_CHECK_ROUTE) => {
                Self::CheckSourceProgressDetails
            }
            (&Method::POST, "/api/v1/sources") => Self::RegisterSource,
            (&Method::POST, source_enrollment::ROUTE) => Self::CheckSourceEnrollment,
            (&Method::POST, "/api/v1/source-batches") => Self::SubmitSource,
            (&Method::POST, "/api/v1/source-batches/check") => Self::CheckSourceBatch,
            (&Method::POST, "/api/v1/transactions/check") => Self::CheckTransaction,
            (&Method::POST, crate::write_proof::CHECK_ROUTE) => Self::CheckWriteProof,
            (&Method::POST, "/api/v1/source-controls") => Self::ApplySourceControl,
            (&Method::POST, source_control_check::FINALIZE_ROUTE) => Self::FinalizeSourcePartition,
            (&Method::POST, "/api/v1/source-controls/check") => Self::CheckSourceControl,
            (&Method::POST, "/api/v1/source-clocks") => Self::ApplyRollingClock,
            (&Method::POST, "/api/v1/source-clocks/check") => Self::CheckRollingClock,
            (&Method::GET, "/api/v1/producer-slots") => Self::ProducerSlots,
            (&Method::POST, "/api/v1/producer-slots") => Self::ProducerSlotLifecycle,
            (&Method::POST, "/api/v1/producer-slots/transactions") => Self::ProducerSlotSubmit,
            (&Method::POST, "/api/v1/transactions") => Self::Submit,
            (&Method::POST, "/api/v1/transactions/fingerprint") => Self::RequestFingerprint,
            (&Method::POST, crate::checkpoint_profile::ROUTE) => Self::Checkpoint,
            (&Method::GET, crate::checkpoint_profile::ROUTE) => Self::CheckpointProfile,
            (&Method::GET, crate::writer_pressure::ROUTE) => Self::WriterPressure,
            (&Method::GET, crate::writer_pressure::SOURCE_ROUTE) => Self::SourceWriterPressure,
            (&Method::POST, "/api/v1/diagnostics/export") => Self::Diagnostics,
            (&Method::POST, crate::snapshot_export::REPORT_SNAPSHOTS_ROUTE) => {
                Self::OpenReportSnapshots
            }
            (&Method::POST, path) if path.starts_with("/api/v1/tables/") => {
                let id = path
                    .strip_prefix("/api/v1/tables/")?
                    .strip_suffix("/inspect")?;
                Self::TableInspection(Id::new(id).ok()?)
            }
            (&Method::POST, path) if path.starts_with("/api/v1/sources/") => {
                let path = path.strip_prefix("/api/v1/sources/")?;
                if let Some(id) = path.strip_suffix("/keys/capacity") {
                    Self::SourceKeyCapacityProjection(Id::new(id).ok()?)
                } else {
                    Self::SourceKey(Id::new(path.strip_suffix("/keys/inspect")?).ok()?)
                }
            }
            (&Method::POST, path) if path.starts_with("/api/v1/views/") => {
                let id = path
                    .strip_prefix("/api/v1/views/")?
                    .strip_suffix("/snapshot-handles")?;
                Self::OpenSnapshot(Id::new(id).ok()?)
            }
            (&Method::GET, path) if path.starts_with("/api/v1/snapshot-handles/") => {
                let (handle, cursor) = path
                    .strip_prefix("/api/v1/snapshot-handles/")?
                    .split_once("/pages/")?;
                Self::SnapshotPage {
                    handle: Id::new(handle).ok()?,
                    cursor: Id::new(cursor).ok()?,
                }
            }
            (&Method::POST, path) if path.starts_with("/api/v1/snapshot-handles/") => {
                let handle = path
                    .strip_prefix("/api/v1/snapshot-handles/")?
                    .strip_suffix("/lookup")?;
                Self::SnapshotLookup(Id::new(handle).ok()?)
            }
            (&Method::DELETE, path) if path.starts_with("/api/v1/snapshot-handles/") => {
                Self::ReleaseSnapshot(
                    Id::new(path.strip_prefix("/api/v1/snapshot-handles/")?).ok()?,
                )
            }
            (&Method::GET, path) => {
                if let Some(key) = path
                    .strip_prefix("/api/v1/producer-slots/")
                    .and_then(|s| s.strip_suffix("/status"))
                {
                    let (raw_slot, raw_generation) = key.split_once('/')?;
                    let slot: u8 = raw_slot.parse().ok()?;
                    let generation: u64 = raw_generation.parse().ok()?;
                    if slot.to_string() != raw_slot || generation.to_string() != raw_generation {
                        return None;
                    }
                    Self::ProducerSlotStatus(ProducerSlotKey {
                        slot,
                        generation: DecimalU64::new(generation),
                    })
                } else if let Some(id) = path
                    .strip_prefix("/api/v1/producers/")
                    .and_then(|s| s.strip_suffix("/status"))
                {
                    Self::ProducerStatus(Id::new(id).ok()?)
                } else if let Some(id) = path
                    .strip_prefix("/api/v1/sources/")
                    .and_then(|s| s.strip_suffix("/clocks"))
                {
                    Self::SourceClocks(Id::new(id).ok()?)
                } else if let Some((id, raw_partition)) = path
                    .strip_prefix("/api/v1/sources/")
                    .and_then(|s| s.split_once("/partitions/"))
                {
                    let partition: u32 = raw_partition.parse().ok()?;
                    if partition.to_string() != raw_partition {
                        return None;
                    }
                    Self::SourceStatus {
                        source_id: Id::new(id).ok()?,
                        partition,
                    }
                } else {
                    let (id, action) = path.strip_prefix("/api/v1/views/")?.split_once('/')?;
                    let id = Id::new(id).ok()?;
                    match action {
                        "plan" => Self::Plan(id),
                        "snapshot" => Self::Snapshot(id),
                        _ => {
                            let size = action.strip_prefix("summary/")?;
                            let preview: usize = size.parse().ok()?;
                            if preview > MAX_VIEW_PREVIEW || preview.to_string() != size {
                                return None;
                            }
                            Self::ViewSummary { view: id, preview }
                        }
                    }
                }
            }
            _ => return None,
        })
    }

    pub(crate) fn unanswered(&self) -> Option<fn() -> Reply> {
        match self {
            Self::CreateTable
            | Self::RegisterView
            | Self::RegisterProducer
            | Self::RegisterSource
            | Self::SubmitSource
            | Self::ApplySourceControl
            | Self::FinalizeSourcePartition
            | Self::ApplyRollingClock
            | Self::AddColumn
            | Self::Submit
            | Self::ProducerSlotLifecycle
            | Self::ProducerSlotSubmit => Some(outcome_unknown),
            Self::BuildView | Self::ReplaceView => Some(view_outcome_unknown),
            Self::Checkpoint => Some(checkpoint_outcome_unknown),
            Self::Gateway(route) if route.writes() => Some(gateway_outcome_unknown),
            _ => None,
        }
    }

    fn event_kind(&self) -> &'static str {
        match self {
            Self::CreateTable => "table_created",
            Self::RegisterView => "view_registered",
            Self::BuildView => "view_built",
            Self::ReplaceView => "generation_changed",
            Self::AddColumn => "schema_migrated",
            Self::RegisterProducer => "producer_registered",
            Self::ProducerSlotLifecycle => "producer_slot_changed",
            _ => "data_committed",
        }
    }

    pub(crate) fn large_reply(&self) -> bool {
        matches!(
            self,
            Self::Catalog
                | Self::CatalogDependencies
                | Self::CheckAddColumn
                | Self::TableInspection(_)
                | Self::Sources { .. }
                | Self::CheckSourceProgress
                | Self::CheckSourceProgressDetails
                | Self::ViewSummary { .. }
                | Self::Validate
                | Self::QueryPreview
                | Self::RelationshipCompleteness
                | Self::Plan(_)
                | Self::Snapshot(_)
                | Self::OpenSnapshot(_)
                | Self::OpenReportSnapshots
                | Self::SnapshotPage { .. }
                | Self::SnapshotLookup(_)
        )
    }

    fn snapshot_lease(&self) -> bool {
        matches!(
            self,
            Self::OpenSnapshot(_)
                | Self::OpenReportSnapshots
                | Self::SnapshotPage { .. }
                | Self::SnapshotLookup(_)
                | Self::ReleaseSnapshot(_)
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

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReadCut {
    pub(crate) instance_id: Id,
    pub(crate) run_id: Id,
    pub(crate) published_commit: DecimalU64,
}

impl ReadCut {
    fn matches(&self, root: &PublishedRead, run: &str) -> bool {
        self.instance_id == root.instance_id
            && self.run_id.as_str() == run
            && self.published_commit.get() == root.state.commit()
    }
}

struct LimitedOutput {
    bytes: Vec<u8>,
    limit: usize,
}
impl io::Write for LimitedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("reply too large"));
        }
        if bytes.len() > self.bytes.capacity() - self.bytes.len() {
            let cap = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(1024)
                .min(self.limit);
            let target = cap.max(self.bytes.len() + bytes.len());
            self.bytes
                .try_reserve_exact(target - self.bytes.len())
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn published(store: &EngineStore, run: &str, id: u64, body: impl Serialize) -> Reply {
    published_at(store.instance_id(), store.published_commit(), run, id, body)
}

fn published_reply<'a, T>(
    instance_id: &'a Id,
    commit: u64,
    run: &'a str,
    id: u64,
    body: T,
) -> PublishedReply<'a, T> {
    PublishedReply {
        published: Published {
            instance_id,
            published_commit: DecimalU64::new(commit),
            run_id: run,
            request_id: id.to_string(),
        },
        body,
    }
}

fn published_at(instance_id: &Id, commit: u64, run: &str, id: u64, body: impl Serialize) -> Reply {
    encode_reply(published_reply(instance_id, commit, run, id, body))
}

#[derive(Deserialize, Serialize)]
pub(crate) struct QueryBuildPreview {
    pub(crate) candidate_rows_upper_bound: DecimalU64,
    pub(crate) inputs: Vec<QueryBuildInput>,
    max_staged_bytes: DecimalU64,
    max_work: DecimalU64,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct QueryBuildInput {
    rows: DecimalU64,
    pub(crate) table_id: Id,
}

pub(crate) fn query_candidate_rows(inputs: &[QueryBuildInput], left_join: bool) -> DecimalU64 {
    let mut upper = 1u64;
    for (side, input) in inputs.iter().enumerate() {
        let rows = input.rows.get();
        upper = upper.saturating_mul(if side == 1 && left_join {
            rows.max(1)
        } else {
            rows
        });
    }
    DecimalU64::new(upper)
}

fn encode_reply(document: impl Serialize) -> Reply {
    encode_reply_bounded(document, LARGE_REPLY_BYTES)
}

fn encode_reply_bounded(document: impl Serialize, limit: usize) -> Reply {
    let mut output = LimitedOutput {
        bytes: Vec::new(),
        limit,
    };
    match serde_json::to_writer(&mut output, &document) {
        Ok(()) => Reply::Encoded(output.bytes),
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
    pub(crate) lifecycle: Option<CatalogRequest>,
    pub(crate) body: Bytes,
    pub(crate) body_budget: Option<OwnedSemaphorePermit>,
    pub(crate) reply_budget: Option<OwnedSemaphorePermit>,
    pub(crate) reply: oneshot::Sender<(Reply, Option<OwnedSemaphorePermit>)>,
    pub(crate) writer_enqueued: Option<Instant>,
}

impl Envelope {
    fn groupable(&self) -> bool {
        matches!(self.route, Route::Submit | Route::ProducerSlotSubmit)
            && self.body.len() <= MAX_GROUP_PAYLOAD_BYTES
    }

    fn respond(self, result: Reply) {
        drop(self.body);
        drop(self.body_budget);
        let _ = self.reply.send((result, self.reply_budget));
    }
}

#[derive(Clone, Serialize)]
struct BuildProgress {
    #[serde(skip_serializing_if = "Option::is_none")]
    view_id: Option<Id>,
    #[serde(skip_serializing_if = "Option::is_none")]
    table_id: Option<Id>,
    operation_id: Id,
    phase: &'static str,
    #[serde(skip)]
    started: Instant,
}

pub(crate) struct EngineAccess {
    active: Mutex<Option<BuildProgress>>,
    published: RwLock<Option<(PublishedRead, Arc<Events>)>>,
    snapshots: Mutex<SnapshotLeases>,
    read_evaluation: Mutex<()>,
    live_directory: OnceLock<GatewayDirectory>,
    writer_queues: Mutex<crate::writer_pressure::WriterQueues>,
}

impl Default for EngineAccess {
    fn default() -> Self {
        Self {
            active: Mutex::new(None),
            published: RwLock::new(None),
            snapshots: Mutex::new(SnapshotLeases::new(SNAPSHOT_LEASE_BYTES, LARGE_REPLY_BYTES)),
            read_evaluation: Mutex::new(()),
            live_directory: OnceLock::new(),
            writer_queues: Mutex::default(),
        }
    }
}

pub(crate) enum AdmissionError {
    Building,
    Full,
    Closed,
}

impl EngineAccess {
    pub(crate) fn live_directory(&self) -> Option<&GatewayDirectory> {
        self.live_directory.get()
    }

    pub(crate) fn doctor_sample(&self) -> Option<Sample> {
        let published = self.published.read().expect("published read root");
        let (root, _) = published.as_ref()?;
        let writer_paused = self.active.lock().expect("writer admission").is_some();
        Some(Sample {
            lifecycle: Lifecycle::from(root.lifecycle),
            gateway_health: root.gateway.as_ref().map(|gateway| gateway.health),
            writer_paused,
            checkpoint_reserve: root.checkpoint_reserve,
            workspace: Workspace {
                instance_id: root.instance_id.clone(),
                published_commit: DecimalU64::new(root.state.commit()),
                checkpoint_cut: root.checkpoint_cut,
                checkpoint_generation: root.wal_generation,
            },
        })
    }

    pub(crate) fn write_epoch(&self) -> Option<Option<Id>> {
        let published = self.published.read().expect("published write authority");
        published
            .as_ref()
            .map(|(snapshot, _)| snapshot.authority_epoch.clone())
    }

    pub(crate) fn admit(
        &self,
        sender: &mpsc::Sender<Envelope>,
        mut command: Envelope,
    ) -> Result<Option<Envelope>, AdmissionError> {
        let mut active = self.active.lock().expect("writer admission");
        if sender.is_closed() {
            return Err(AdmissionError::Closed);
        }
        if command.route.snapshot_lease()
            || matches!(
                command.route,
                Route::ViewSummary { .. }
                    | Route::QueryPreview
                    | Route::CatalogDependencies
                    | Route::CheckAddColumn
                    | Route::CheckSourceBatch
                    | Route::CheckTransaction
                    | Route::CheckRollingClock
                    | Route::CheckSourceControl
                    | Route::CheckSourceProgress
                    | Route::CheckSourceProgressDetails
                    | Route::CheckSourceEnrollment
                    | Route::CheckWriteProof
                    | Route::WriterPressure
                    | Route::SourceWriterPressure
            )
        {
            return Ok(Some(command));
        }
        if active.is_some() {
            return if command.route.unanswered().is_some()
                || matches!(command.route, Route::Gateway(_))
            {
                Err(AdmissionError::Building)
            } else {
                Ok(Some(command))
            };
        }
        let reserved = command.lifecycle.as_ref().map(|request| {
            let (view_id, table_id, operation_id) = match request {
                CatalogRequest::View(ViewLifecycleRequest::Build(request)) => {
                    (Some(request.view_id.clone()), None, &request.operation_id)
                }
                CatalogRequest::View(ViewLifecycleRequest::Replace(request)) => {
                    (Some(request.view_id.clone()), None, &request.operation_id)
                }
                CatalogRequest::AddColumn(request) => {
                    (None, Some(request.table_id.clone()), &request.operation_id)
                }
            };
            BuildProgress {
                view_id,
                table_id,
                operation_id: operation_id.clone(),
                phase: "queued",
                started: Instant::now(),
            }
        });
        // The writer takes this lock before staging, so it sees the reservation
        // even if it receives the command immediately.
        let mut writer_queues = matches!(
            command.route,
            Route::Submit | Route::ProducerSlotSubmit | Route::SubmitSource
        )
        .then(|| self.writer_queues.lock().expect("writer queues"));
        let mut queue = writer_queues.as_mut().map(|queues| {
            if matches!(command.route, Route::SubmitSource) {
                &mut queues.sources
            } else {
                &mut queues.direct
            }
        });
        command.writer_enqueued = queue.as_ref().map(|_| Instant::now());
        sender.try_send(command).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => {
                if let Some(queue) = &mut queue {
                    queue.refused();
                }
                AdmissionError::Full
            }
            mpsc::error::TrySendError::Closed(_) => AdmissionError::Closed,
        })?;
        if let Some(queue) = &mut queue {
            queue.admitted();
        }
        *active = reserved;
        Ok(None)
    }

    fn start_queued(&self, commands: &[Envelope]) {
        let mut admitted = commands
            .iter()
            .filter_map(|command| {
                command
                    .writer_enqueued
                    .map(|enqueued| (&command.route, enqueued))
            })
            .peekable();
        if admitted.peek().is_some() {
            let mut queues = self.writer_queues.lock().expect("writer queues");
            let started = Instant::now();
            for (route, enqueued) in admitted {
                let queue = if matches!(route, Route::SubmitSource) {
                    &mut queues.sources
                } else {
                    &mut queues.direct
                };
                queue.start(started.duration_since(enqueued));
            }
        }
    }

    fn begin(&self) {
        self.active
            .lock()
            .expect("writer admission")
            .as_mut()
            .expect("reserved build")
            .phase = "building";
    }

    fn check_build(&self, point: LifecycleCheck, disconnected: bool) -> rowvane_core::Result<()> {
        let mut active = self.active.lock().expect("writer admission");
        let build = active.as_mut().expect("reserved build");
        if disconnected {
            return Err(Error::new(
                "VIEW_BUILD_CANCELLED",
                "view build cancelled before append",
            ));
        }
        if build.started.elapsed() >= VIEW_BUILD_TIME {
            return Err(Error::new(
                "VIEW_BUILD_TIMEOUT",
                "view build deadline elapsed before append",
            ));
        }
        if point == LifecycleCheck::BeforeAppend {
            build.phase = "committing";
        }
        Ok(())
    }

    fn refresh(
        &self,
        store: &EngineStore,
        events: &Arc<Events>,
        build_finished: bool,
        gateway: Option<&Gateway>,
        announce: impl FnOnce(),
    ) {
        self.install(
            PublishedRead::capture(store, gateway),
            events,
            build_finished,
            announce,
        );
    }

    fn install(
        &self,
        root: PublishedRead,
        events: &Arc<Events>,
        build_finished: bool,
        announce: impl FnOnce(),
    ) {
        let mut published = self.published.write().expect("published read root");
        // A reader reacting to an event can only take the lock after its root
        // is installed. An older reader cannot receive a future cursor.
        announce();
        *published = Some((root, events.clone()));
        if build_finished {
            self.active.lock().expect("writer admission").take();
        }
    }

    pub(crate) fn read(&self, command: Envelope) -> (Reply, Option<OwnedSemaphorePermit>) {
        if matches!(
            command.route,
            Route::WriterPressure | Route::SourceWriterPressure
        ) {
            let (instance, run, commit, widths, direct, sources) = {
                // Keep the published root fixed until the bounded live sample is copied.
                let published = self.published.read().expect("published read root");
                let (root, events) = published.as_ref().expect("initialized published read root");
                let queues = self.writer_queues.lock().expect("writer queues");
                (
                    root.instance_id.clone(),
                    events.run_id().to_owned(),
                    root.state.commit(),
                    root.wal_data_syncs_by_width,
                    queues.direct.report(),
                    matches!(command.route, Route::SourceWriterPressure)
                        .then(|| queues.sources.source_report()),
                )
            };
            let mut fields = json!({"direct_queue":direct,"wal_data_syncs_by_width":widths});
            if let Some(sources) = sources {
                fields["source_queue"] = json!(sources);
            }
            let reply = published_at(&instance, commit, &run, command.id, fields);
            return (reply, command.reply_budget);
        }
        if command.route.snapshot_lease() {
            let reply = self.leased_snapshot(&command).unwrap_or_else(engine_error);
            return (reply, command.reply_budget);
        }
        if let Route::ViewSummary { view, preview } = &command.route {
            let reply = self
                .view_summary(view, *preview, command.id)
                .unwrap_or_else(engine_error);
            return (reply, command.reply_budget);
        }
        if matches!(
            command.route,
            Route::QueryPreview
                | Route::CheckSourceBatch
                | Route::CheckTransaction
                | Route::CheckRollingClock
                | Route::CheckSourceControl
                | Route::CheckAddColumn
        ) {
            let reply = match command.route {
                Route::CheckSourceBatch => self.check_source_batch(&command),
                Route::CheckTransaction => self.check_transaction(&command),
                Route::CheckRollingClock => self.check_rolling_clock(&command),
                Route::CheckSourceControl => self.check_source_control(&command),
                Route::CheckAddColumn => self.check_schema_migration(&command),
                _ => self.preview_query(&command),
            }
            .unwrap_or_else(engine_error);
            return (reply, command.reply_budget);
        }
        if matches!(
            command.route,
            Route::CheckSourceProgress | Route::CheckSourceProgressDetails
        ) {
            let reply = self
                .check_source_progress(&command)
                .unwrap_or_else(engine_error);
            return (reply, command.reply_budget);
        }
        if matches!(command.route, Route::CatalogDependencies) {
            let reply = self
                .read_catalog_dependencies(&command)
                .unwrap_or_else(engine_error);
            return (reply, command.reply_budget);
        }
        // Hold a shared borrow until serialization ends. A reply owns its bytes,
        // so slow connections cannot retain a succession of retired roots.
        let published = self.published.read().expect("published read root");
        let (root, events) = published.as_ref().expect("initialized published read root");
        let progress = self.active.lock().expect("writer admission").clone();
        let reply = root
            .read(
                events,
                command.id,
                command.route,
                &command.body,
                progress.as_ref(),
            )
            .unwrap_or_else(engine_error);
        (reply, command.reply_budget)
    }

    fn check_source_progress(&self, command: &Envelope) -> Result<Reply, Error> {
        let requirements = source_handoff::parse_requirements(&command.body)?;
        let (inventory, run, details_state) = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            let run = Id::new(events.run_id())?;
            if requirements.includes_rolling_clocks() && root.options.disk_state {
                return Err(source_handoff::rolling_unavailable());
            }
            let inventory = SourceInventory::capture(
                &root.state,
                &root.instance_id,
                &run,
                &root.source_lineage,
                requirements.includes_clocks(),
                requirements.includes_rolling_clocks(),
            )?;
            let details_state = matches!(command.route, Route::CheckSourceProgressDetails)
                .then(|| Arc::clone(&root.state));
            (inventory, run, details_state)
        };
        let (instance, commit) = inventory.cut();
        let instance = instance.clone();
        let report = source_handoff::check_inventory(&requirements, inventory, &run)?;
        let document = if let Some(state) = details_state {
            let details = requirements
                .watermark_sources()
                .map(|source_id| state.source_clock_details(source_id))
                .collect::<Result<Vec<_>, _>>()?;
            json!({"report": report, "partition_details": details})
        } else {
            json!({"report": report})
        };
        let reply = published_at(&instance, commit.get(), run.as_str(), command.id, document);
        if matches!(&reply, Reply::Encoded(bytes) if bytes.len() > source_handoff::MAX_REPORT_BYTES)
        {
            return Err(Error::new(
                "SOURCE_PROGRESS_LIMIT",
                "the checked report exceeds the report byte limit",
            ));
        }
        Ok(reply)
    }

    fn view_summary(&self, view: &Id, preview: usize, id: u64) -> Result<Reply, Error> {
        #[derive(Serialize)]
        struct Summary<'a> {
            view_id: &'a Id,
            generation: DecimalU64,
            total_rows: DecimalU64,
            total_multiplicity: String,
            columns: &'a [Column],
            rows: SnapshotRows<'a>,
            event_cursor: Cursor<'a>,
        }

        let published = self.published.read().expect("published read root");
        let (root, events) = published.as_ref().expect("initialized published read root");
        let snapshot = root.state.database().snapshot_ref(view.as_str())?;
        let (commit, generation) = (snapshot.commit, snapshot.generation);
        let columns = if preview == 0 {
            Vec::new()
        } else {
            snapshot.columns.to_vec()
        };
        let result = snapshot.result.clone();
        let (instance, events) = (root.instance_id.clone(), Arc::clone(events));
        drop(published);

        // A bounded read owns only its selected result until serialization completes.
        Ok(published_at(
            &instance,
            commit,
            events.run_id(),
            id,
            Summary {
                view_id: view,
                generation: DecimalU64::new(generation),
                total_rows: DecimalU64::new(result.rows().len() as u64),
                total_multiplicity: result.total_multiplicity()?.to_string(),
                columns: &columns,
                rows: SnapshotRows(&result, preview),
                event_cursor: events.cursor(commit),
            },
        ))
    }

    pub(crate) fn expire_snapshot_leases(&self) {
        if let Ok(mut snapshots) = self.snapshots.try_lock() {
            snapshots.purge(Instant::now());
        }
    }

    pub(crate) fn start_export(
        &self,
        handle: &Id,
        confirmed: bool,
    ) -> rowvane_core::Result<(LeaseExport, Vec<u8>)> {
        let encrypted = self
            .published
            .read()
            .expect("published read root")
            .as_ref()
            .is_some_and(|(root, _)| root.options.workspace_key.is_some());
        if encrypted && !confirmed {
            return Err(Error::new(
                "PLAINTEXT_EXPORT_CONFIRMATION",
                "confirm the download of unencrypted rows before exporting",
            ));
        }
        self.snapshots
            .lock()
            .expect("snapshot leases")
            .start_export(handle, Instant::now())
    }

    pub(crate) fn export_chunk(&self, export: &mut LeaseExport) -> rowvane_core::Result<Vec<u8>> {
        self.snapshots
            .lock()
            .expect("snapshot leases")
            .export_chunk(export, Instant::now())
    }

    fn leased_snapshot(&self, command: &Envelope) -> Result<Reply, Error> {
        // Serialize lease operations before pinning a published root. Only one
        // opening request can temporarily own an old engine root at a time.
        let mut snapshots = self.snapshots.lock().expect("snapshot leases");
        let published = self.published.read().expect("published read root");
        let (root, events) = published.as_ref().expect("initialized published read root");
        let instance = root.instance_id.clone();
        let events = events.clone();
        let current_commit = root.state.commit();
        let reply = match &command.route {
            Route::OpenSnapshot(view) => {
                let state = root.state.clone();
                let lineage = root.source_lineage.clone();
                let disk_state = root.options.disk_state;
                drop(published);
                let input: OpenSnapshot = decode(&command.body)?;
                let expected_generation = if let Some(source) = input.after_source {
                    if input.after_write.is_none() {
                        return Err(Error::new(
                            "INVALID_BODY",
                            "a source snapshot guard requires a write proof",
                        ));
                    }
                    if source.minimum.instance_id != instance
                        || source.minimum.run_id.as_str() != events.run_id()
                        || source.minimum.published_commit.get() > current_commit
                    {
                        return Err(Error::new(
                            "WORKSPACE_CHANGED",
                            "the live workspace changed before opening the report",
                        ));
                    }
                    source.proof.verify_pinned(
                        &state,
                        &instance,
                        &source.minimum.run_id,
                        &lineage,
                        disk_state,
                    )?;
                    Some(source.generation)
                } else {
                    None
                };
                if let Some(proof) = input.after_write {
                    proof.verify(&instance, &lineage, &state)?;
                }
                let width = usize::try_from(input.page_size.get()).map_err(|_| {
                    Error::new(
                        "INVALID_SNAPSHOT_PAGE_SIZE",
                        "page size is outside the supported range",
                    )
                })?;
                let snapshot = state.database().snapshot_ref(view.as_str())?;
                crate::view_cli::check_expected_generation(
                    expected_generation,
                    DecimalU64::new(snapshot.generation),
                )?;
                let page = snapshots.open_with_lineage(
                    &instance,
                    events.run_id(),
                    snapshot,
                    width,
                    Instant::now(),
                    input.include_lineage.then_some(lineage),
                )?;
                drop(state);
                encode_reply(page)
            }
            Route::OpenReportSnapshots => {
                let state = root.state.clone();
                let lineage = root.source_lineage.clone();
                drop(published);
                let input: OpenReportSnapshots = decode(&command.body)?;
                crate::snapshot_export::check_report_views(&input.views)?;
                if input.minimum.instance_id != instance
                    || input.minimum.run_id.as_str() != events.run_id()
                    || input.minimum.published_commit.get() > current_commit
                {
                    return Err(Error::new(
                        "WORKSPACE_CHANGED",
                        "the live workspace changed before opening the reports",
                    ));
                }
                if let Some(proof) = input.after_write {
                    proof.verify(&instance, &lineage, &state)?;
                }
                let [first, second] = &input.views;
                let first_snapshot = state.database().snapshot_ref(first.view_id.as_str())?;
                let second_snapshot = state.database().snapshot_ref(second.view_id.as_str())?;
                for (view, snapshot) in [(first, &first_snapshot), (second, &second_snapshot)] {
                    crate::view_cli::check_expected_generation(
                        Some(view.generation),
                        DecimalU64::new(snapshot.generation),
                    )?;
                }
                snapshots.open_pair(
                    &instance,
                    events.run_id(),
                    [first_snapshot, second_snapshot],
                    Instant::now(),
                    |snapshots| {
                        #[derive(Serialize)]
                        struct ReportSnapshots<'a> {
                            instance_id: &'a Id,
                            run_id: &'a str,
                            published_commit: DecimalU64,
                            snapshots: [crate::snapshot_leases::SnapshotPage<'a>; 2],
                        }
                        let reply = encode_reply(ReportSnapshots {
                            instance_id: &instance,
                            run_id: events.run_id(),
                            published_commit: DecimalU64::new(current_commit),
                            snapshots,
                        });
                        match reply {
                            Reply::Encoded(_) => Ok(reply),
                            _ => Err(Error::new(
                                "RESPONSE_LIMIT",
                                "the two snapshot pages exceed the reply limit",
                            )),
                        }
                    },
                )?
            }
            Route::SnapshotPage { handle, cursor } => {
                drop(published);
                let page = snapshots.page(handle, cursor, Instant::now())?;
                encode_reply(page)
            }
            Route::SnapshotLookup(handle) => {
                drop(published);
                let prefix = vec![snapshot_lookup_key(&command.body)?];
                let lookup = snapshots.lookup(handle, &prefix, Instant::now())?;
                encode_reply_bounded(lookup, LOOKUP_BYTES)
            }
            Route::ReleaseSnapshot(handle) => {
                drop(published);
                snapshots.release(handle, Instant::now())?;
                published_at(
                    &instance,
                    current_commit,
                    events.run_id(),
                    command.id,
                    json!({"handle":handle,"released":true}),
                )
            }
            _ => unreachable!("only lease routes use the snapshot registry"),
        };
        Ok(reply)
    }
}

pub(crate) enum Startup {
    Recovering,
    Open(Arc<Events>),
    Failed(Error),
}

pub(crate) struct EngineTask {
    pub(crate) commands: mpsc::Sender<Envelope>,
    pub(crate) access: Arc<EngineAccess>,
    pub(crate) startup: watch::Receiver<Startup>,
    pub(crate) thread: thread::JoinHandle<()>,
}

pub(crate) fn start(
    open: impl FnOnce() -> rowvane_core::Result<EngineStore> + Send + 'static,
    run_id: String,
    gateway_dir: Option<Arc<GatewayDirectory>>,
    restored: Option<WorkspaceRestore>,
) -> io::Result<EngineTask> {
    let (startup, watcher) = watch::channel(Startup::Recovering);
    let (tx, mut rx) = mpsc::channel::<Envelope>(32);
    let access = Arc::new(EngineAccess::default());
    let writer = access.clone();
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
            if let Ok((path, folder)) = store.pin_native_root() {
                let _ = writer.live_directory.set(GatewayDirectory { path, folder });
            }
            let mut gateway = match gateway_dir
                .as_ref()
                .map(|directory| Gateway::open_bound(directory, &mut store, restored.as_ref()))
                .transpose()
            {
                Ok(gateway) => gateway,
                Err(error) => {
                    startup.send_replace(Startup::Failed(error));
                    return;
                }
            };
            if let Some(gateway) = &mut gateway {
                while gateway.drive_one(&mut store) {}
            }
            store.set_commit_summaries(true);
            let events = Arc::new(Events::new(
                store.published_commit(),
                run_id,
                store.instance_id().clone(),
            ));
            writer.refresh(&store, &events, false, gateway.as_ref(), || {});
            startup.send_replace(Startup::Open(Arc::clone(&events)));
            let mut deferred = None;
            while let Some(command) = deferred.take().or_else(|| rx.blocking_recv()) {
                let command = if store.options().group_commit
                    && store.lifecycle() == StoreLifecycle::Ready
                    && command.groupable()
                    && !rx.is_empty()
                    && gateway
                        .as_ref()
                        .is_none_or(|gateway| matches!(gateway.has_pending_work(), Ok(false)))
                {
                    let deadline = Instant::now() + GROUP_COLLECTION_TIME;
                    let mut group = collect_group(command, &mut rx, &mut deferred, deadline);
                    if group.len() > 1 {
                        execute_group(&writer, &mut store, &events, gateway.as_ref(), group);
                        continue;
                    }
                    group.pop().expect("group includes the first command")
                } else {
                    command
                };
                writer.start_queued(std::slice::from_ref(&command));
                let Envelope {
                    id,
                    route,
                    lifecycle,
                    body,
                    body_budget,
                    reply_budget,
                    reply,
                    writer_enqueued: _,
                } = command;
                // A waiter can disappear after admission. The engine still resolves the command.
                let build_finished = lifecycle.is_some();
                if build_finished {
                    writer.begin();
                }
                let barrier = if let (Some(CatalogRequest::AddColumn(request)), Some(gateway)) =
                    (&lifecycle, gateway.as_mut())
                    && store.lifecycle() == StoreLifecycle::Ready
                    && matches!(store.schema_migration_receipt(request), Ok(None))
                {
                    drain_for_migration(&writer, &mut store, gateway, &events, || reply.is_closed())
                } else {
                    Ok(())
                };
                let before = store.published_commit();
                let kind = route.event_kind();
                let writing = route.unanswered().is_some() && !matches!(route, Route::Gateway(_));
                let (result, lifecycle_receipt) = if let Some(request) = lifecycle {
                    match barrier {
                        Ok(()) => execute_lifecycle(&mut store, &events, id, request, |point| {
                            writer.check_build(point, reply.is_closed())
                        }),
                        Err(error) => (engine_error(error), None),
                    }
                } else if let Route::Gateway(route) = route {
                    let result = match &mut gateway {
                        Some(gateway) => gateway
                            .execute(route, &body, store.lifecycle())
                            .map(|value| published(&store, events.run_id(), id, value))
                            .unwrap_or_else(engine_error),
                        None => Reply::error(
                            StatusCode::NOT_FOUND,
                            "GATEWAY_NOT_CONFIGURED",
                            "the delivery gateway is not configured",
                            false,
                        ),
                    };
                    (result, None)
                } else {
                    (
                        execute_inner(&mut store, &events, id, route, &body, gateway.as_ref())
                            .unwrap_or_else(engine_error),
                        None,
                    )
                };
                if writing {
                    let cut = store.published_commit();
                    let trace = store.take_commit_summary().map(|summary| (id, summary));
                    writer.refresh(&store, &events, build_finished, gateway.as_ref(), || {
                        if before != cut {
                            events.publish(cut, kind, trace, lifecycle_receipt.as_ref());
                        }
                    });
                }
                drop(body);
                drop(body_budget);
                let _ = reply.send((result, reply_budget));
                if let Some(gateway) = &mut gateway {
                    loop {
                        let can_deliver = writer.active.lock().expect("writer admission").is_none();
                        if !can_deliver {
                            break;
                        }
                        let progress =
                            drive_gateway_once(&writer, &mut store, gateway, &events, Some(id));
                        if !progress || deferred.is_some() || !rx.is_empty() {
                            break;
                        }
                    }
                }
            }
        })?;
    Ok(EngineTask {
        commands: tx,
        access,
        startup: watcher,
        thread: owner,
    })
}

fn collect_group(
    first: Envelope,
    rx: &mut mpsc::Receiver<Envelope>,
    deferred: &mut Option<Envelope>,
    deadline: Instant,
) -> Vec<Envelope> {
    let mut bytes = first.body.len();
    let mut group = vec![first];
    while group.len() < MAX_GROUP_FRAMES && Instant::now() < deadline {
        let Ok(next) = rx.try_recv() else { break };
        if !next.groupable() || next.body.len() > MAX_GROUP_PAYLOAD_BYTES - bytes {
            *deferred = Some(next);
            break;
        }
        bytes += next.body.len();
        group.push(next);
    }
    group
}

fn execute_group(
    writer: &EngineAccess,
    store: &mut EngineStore,
    events: &Arc<Events>,
    gateway: Option<&Gateway>,
    commands: Vec<Envelope>,
) {
    writer.start_queued(&commands);
    let replies: Vec<_> = commands
        .into_iter()
        .map(|command| RefCell::new(Some((command, Value::Null))))
        .collect();
    let reserved = gateway.map(Gateway::producer);
    let outcomes = store.submit_group(
        replies.len(),
        |store, index| {
            let mut reply = replies[index].borrow_mut();
            let (command, fields) = reply.as_mut().expect("queued group command");
            let (submission, response_fields) =
                data_submission(store, &command.route, &command.body, reserved)?;
            *fields = response_fields;
            Ok(submission)
        },
        |store, index, receipt, trace| {
            let (command, fields) = replies[index].take().expect("new group commit has a reply");
            let cut = receipt.commit();
            // The group owns the fault guard until the last synchronized root is installed.
            let root = PublishedRead::capture_lifecycle(store, gateway, StoreLifecycle::Ready);
            writer.install(root, events, false, || {
                events.publish(
                    cut,
                    command.route.event_kind(),
                    trace.map(|summary| (command.id, summary)),
                    None,
                );
            });
            let reply = committed(
                store,
                events.run_id(),
                command.id,
                cut - 1,
                CommitOutcome::Committed(receipt.clone()),
                fields,
            );
            command.respond(reply);
        },
    );
    store.take_commit_summary();
    // A fallback append can rotate the checkpoint and still refuse the write.
    writer.refresh(store, events, false, gateway, || {});
    for (reply, outcome) in replies.into_iter().zip(outcomes) {
        if let Some((command, fields)) = reply.into_inner() {
            let reply = committed(
                store,
                events.run_id(),
                command.id,
                store.published_commit(),
                outcome,
                fields,
            );
            command.respond(reply);
        }
    }
}

fn drive_gateway_once(
    writer: &EngineAccess,
    store: &mut EngineStore,
    gateway: &mut Gateway,
    events: &Arc<Events>,
    request_id: Option<u64>,
) -> bool {
    let before = store.published_commit();
    let progress = gateway.drive_one(store);
    let cut = store.published_commit();
    let trace = request_id.zip(store.take_commit_summary());
    writer.refresh(store, events, false, Some(gateway), || {
        if before != cut {
            events.publish(cut, "data_committed", trace, None);
        }
    });
    progress
}

fn drain_for_migration(
    writer: &EngineAccess,
    store: &mut EngineStore,
    gateway: &mut Gateway,
    events: &Arc<Events>,
    disconnected: impl Fn() -> bool,
) -> rowvane_core::Result<()> {
    while gateway.has_pending_work()? {
        writer.check_build(LifecycleCheck::BeforeStaging, disconnected())?;
        if !drive_gateway_once(writer, store, gateway, events, None) {
            return Err(Error::new(
                "MIGRATION_GATEWAY_PENDING",
                "earlier gateway submissions still require delivery",
            ));
        }
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableInput {
    pub(crate) table_id: Id,
    pub(crate) definition: TableDefinition,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ViewInput {
    pub(crate) view_id: Id,
    pub(crate) name: Identifier,
    pub(crate) sql: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProducerInput {
    producer_id: Id,
    definition: RegistrationDefinition,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceInput {
    pub(crate) source_id: Id,
    pub(crate) definition: SourceDefinition,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransactionInput {
    producer_id: Id,
    sequence: DecimalU64,
    expected_commit: Option<DecimalU64>,
    mutations: Vec<Mutation>,
    #[serde(default)]
    schema_versions: std::collections::BTreeMap<Id, DecimalU64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SlotTransactionInput {
    key: ProducerSlotKey,
    sequence: DecimalU64,
    expected_commit: Option<DecimalU64>,
    mutations: Vec<Mutation>,
    #[serde(default)]
    schema_versions: std::collections::BTreeMap<Id, DecimalU64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SqlInput {
    sql: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenSnapshot {
    page_size: DecimalU64,
    #[serde(default, deserialize_with = "snapshot_write_proof")]
    after_write: Option<crate::write_proof::WriteProof>,
    #[serde(default)]
    include_lineage: bool,
    #[serde(default, deserialize_with = "snapshot_source_guard")]
    after_source: Option<SnapshotSourceGuard>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SnapshotSourceGuard {
    proof: source_handoff::SourceProof,
    minimum: ReadCut,
    generation: DecimalU64,
}

fn snapshot_source_guard<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SnapshotSourceGuard>, D::Error> {
    let raw = Value::deserialize(deserializer)?;
    let guard: SnapshotSourceGuard =
        serde_json::from_value(raw.clone()).map_err(serde::de::Error::custom)?;
    if serde_json::to_value(&guard).ok().as_ref() != Some(&raw)
        || !serde_json::to_vec(&guard.proof)
            .is_ok_and(|bytes| bytes.len() <= source_handoff::MAX_INPUT_BYTES)
    {
        return Err(serde::de::Error::custom(
            "expected a bounded typed source proof guard",
        ));
    }
    Ok(Some(guard))
}

fn snapshot_lookup_key(body: &[u8]) -> Result<rowvane_core::Value, Error> {
    // Derived struct decoders also accept positional arrays. Require both JSON objects here.
    let mut input: serde_json::Map<String, Value> = decode(body)?;
    input
        .remove("key")
        .filter(|key| input.is_empty() && key.is_object())
        .and_then(|key| serde_json::from_value(key).ok())
        .ok_or_else(|| Error::new("INVALID_BODY", "expected a single typed lookup key"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenReportSnapshots {
    minimum: ReadCut,
    views: [crate::snapshot_export::ReportView; 2],
    #[serde(default, deserialize_with = "snapshot_write_proof")]
    after_write: Option<crate::write_proof::WriteProof>,
}

fn snapshot_write_proof<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<crate::write_proof::WriteProof>, D::Error> {
    let raw = Value::deserialize(deserializer)?;
    crate::write_proof::WriteProof::decode_document(raw)
        .map(Some)
        .map_err(serde::de::Error::custom)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

pub(crate) fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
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

fn lifecycle(status: StoreLifecycle) -> &'static str {
    match status {
        StoreLifecycle::Ready => "ready",
        StoreLifecycle::Faulted => "faulted",
        StoreLifecycle::ReconciliationRequired => "reconciliation_required",
    }
}

#[cfg(test)]
fn execute(store: &mut EngineStore, events: &Events, id: u64, route: Route, body: &[u8]) -> Reply {
    execute_inner(store, events, id, route, body, None).unwrap_or_else(engine_error)
}

fn execute_inner(
    store: &mut EngineStore,
    events: &Events,
    id: u64,
    route: Route,
    body: &[u8],
    gateway: Option<&Gateway>,
) -> Result<Reply, Error> {
    if route.unanswered().is_none() {
        return PublishedRead::capture(store, gateway).read(events, id, route, body, None);
    }
    let run = events.run_id();
    let reserved_producer = gateway.map(Gateway::producer);
    Ok(match route {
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
            reject_reserved_producer(
                store,
                &input.producer_id,
                reserved_producer,
                Some(&input.definition.label),
            )?;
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
        Route::RegisterSource => {
            let input: SourceInput = decode(body)?;
            let before = store.published_commit();
            let result = store.register_source(input.source_id.clone(), input.definition);
            committed(
                store,
                run,
                id,
                before,
                result,
                json!({"source_id":input.source_id}),
            )
        }
        Route::SubmitSource => {
            let input: SourceBatch = decode(body)?;
            let before = store.published_commit();
            let fields = json!({"source_id":input.source_id,"partition":input.partition});
            let result = store.submit_source(input);
            committed(store, run, id, before, result, fields)
        }
        Route::ApplySourceControl | Route::FinalizeSourcePartition => {
            let before = store.published_commit();
            let (input, checked) = if matches!(route, Route::FinalizeSourcePartition) {
                let source_control_check::Finalization {
                    expected,
                    authority_epoch,
                    request,
                } = decode(body)?;
                if !matches!(request.action, SourceControlAction::EndPartition) {
                    return Err(Error::new(
                        "INVALID_BODY",
                        "checked partition finalization needs an end request",
                    ));
                }
                if &expected.instance_id != store.instance_id() {
                    return Err(Error::new(
                        "SOURCE_CONTROL_CHECK_CUT_CHANGED",
                        "the checked request belongs to a different instance",
                    ));
                }
                if authority_epoch.as_ref()
                    != store.write_authority().map(|authority| &authority.epoch)
                {
                    return Err(Error::new(
                        "SOURCE_CONTROL_CHECK_AUTHORITY_CHANGED",
                        "the checked request belongs to a different write authority",
                    ));
                }
                (
                    request,
                    Some((expected.published_commit, expected.run_id.as_str() == run)),
                )
            } else {
                (decode::<SourceControl>(body)?, None)
            };
            let fields = json!({"source_id":input.source_id,"partition":input.partition,"sequence":input.sequence});
            let result = store.apply_source_control_at_cut(input, checked);
            committed(store, run, id, before, result, fields)
        }
        Route::ApplyRollingClock => {
            let input: RollingClock = decode(body)?;
            let before = store.published_commit();
            let fields = json!({"source_id":input.source_id,"sequence":input.sequence});
            let result = store.apply_rolling_clock(input);
            committed(store, run, id, before, result, fields)
        }
        Route::ProducerSlotLifecycle => {
            let request: ProducerSlotRequest = decode(body)?;
            let before = store.published_commit();
            let result = store.apply_producer_slot(request);
            committed(store, run, id, before, result, json!({}))
        }
        Route::ProducerSlotSubmit | Route::Submit => {
            let (submission, fields) = data_submission(store, &route, body, reserved_producer)?;
            let before = store.published_commit();
            let result = store.submit_data(submission);
            committed(store, run, id, before, result, fields)
        }
        Route::Checkpoint => {
            use crate::checkpoint_profile::{Profile, Request};
            let input: Request = if body.is_empty() {
                Request::default()
            } else {
                decode(body)?
            };
            match store.checkpoint() {
                CheckpointOutcome::Completed(report) => {
                    let mut body = json!({
                        "outcome":"completed","cut":report.cut.to_string(),"generation":report.generation.to_string(),
                        "bytes":report.bytes.to_string(),"already_current":report.already_current,
                    });
                    if input.include_profile {
                        body["profile"] = json!(store.last_checkpoint_profile().map(Profile::from));
                    }
                    published(store, run, id, body)
                }
                CheckpointOutcome::Rejected(e) => engine_error(e),
                CheckpointOutcome::Unknown(_) => checkpoint_outcome_unknown(),
            }
        }
        _ => unreachable!("view lifecycle request is handled by the writer"),
    })
}

fn reject_reserved_producer(
    store: &EngineStore,
    producer: &Id,
    reserved: Option<&Id>,
    requested_label: Option<&str>,
) -> Result<(), Error> {
    if reserved == Some(producer)
        || [store.producer_label(producer), requested_label]
            .into_iter()
            .flatten()
            .any(|label| Gateway::owns_label(producer, label))
    {
        return Err(Error::new(
            "GATEWAY_PRODUCER_RESERVED",
            "the delivery gateway owns this producer",
        ));
    }
    Ok(())
}

fn transaction_request(body: &[u8]) -> Result<(Id, DecimalU64, Request), Error> {
    Ok(decode::<TransactionInput>(body)?.into_parts())
}

impl TransactionInput {
    fn into_parts(self) -> (Id, DecimalU64, Request) {
        (
            self.producer_id,
            self.sequence,
            Request {
                expected_commit: self.expected_commit,
                operations: self.mutations,
                schema_versions: self.schema_versions,
            },
        )
    }
}

impl SlotTransactionInput {
    fn into_parts(self) -> (ProducerSlotKey, DecimalU64, Request) {
        (
            self.key,
            self.sequence,
            Request {
                schema_versions: self.schema_versions,
                expected_commit: self.expected_commit,
                operations: self.mutations,
            },
        )
    }
}

fn data_submission(
    store: &EngineStore,
    route: &Route,
    body: &[u8],
    reserved: Option<&Id>,
) -> Result<(GroupSubmission, Value), Error> {
    let (origin, sequence, request, fields) = match route {
        Route::Submit => {
            let (producer_id, sequence, request) = transaction_request(body)?;
            reject_reserved_producer(store, &producer_id, reserved, None)?;
            let fields = json!({"producer_id":producer_id,"sequence":sequence});
            (
                GroupOrigin::Producer(producer_id),
                sequence,
                request,
                fields,
            )
        }
        Route::ProducerSlotSubmit => {
            let (key, sequence, request) = decode::<SlotTransactionInput>(body)?.into_parts();
            let fields = json!({"key":key,"sequence":sequence});
            (GroupOrigin::Slot(key), sequence, request, fields)
        }
        _ => unreachable!("only data transactions are groupable"),
    };
    Ok((
        GroupSubmission {
            origin,
            sequence: sequence.get(),
            request,
        },
        fields,
    ))
}

fn execute_lifecycle(
    store: &mut EngineStore,
    events: &Events,
    id: u64,
    request: CatalogRequest,
    check: impl FnMut(LifecycleCheck) -> rowvane_core::Result<()>,
) -> (Reply, Option<ViewLifecycleReceipt>) {
    let before = store.published_commit();
    let request = match request {
        CatalogRequest::View(request) => request,
        CatalogRequest::AddColumn(request) => {
            let fields = json!({"operation_id":request.operation_id,"table_id":request.table_id});
            let result = store.apply_schema_migration_controlled(request, check);
            return (
                committed(store, events.run_id(), id, before, result, fields),
                None,
            );
        }
    };
    match store.apply_view_lifecycle_controlled(request, check) {
        CommitOutcome::Committed(DurableReceipt::ViewLifecycle(receipt)) => {
            let reply = published(
                store,
                events.run_id(),
                id,
                json!({
                    "outcome": "committed", "commit_id": receipt.commit,
                    "generation": receipt.generation, "operation_id": receipt.operation_id,
                    "view_id": receipt.view_id, "replayed_receipt": before == store.published_commit(),
                }),
            );
            (reply, Some(receipt))
        }
        CommitOutcome::Rejected(error) => (engine_error(error), None),
        _ => (view_outcome_unknown(), None),
    }
}

struct PublishedRead {
    state: Arc<DurableState>,
    instance_id: Id,
    lifecycle: StoreLifecycle,
    options: StoreOptions,
    recovery: RecoveryReport,
    producer_count: usize,
    estimated_state_bytes: DecimalU64,
    active_wal_bytes: DecimalU64,
    checkpoint_cut: DecimalU64,
    checkpoint_profile: Option<rowvane_core::storage::CheckpointProfile>,
    wal_data_syncs_by_width: [DecimalU64; MAX_GROUP_FRAMES],
    checkpoint_reserve: u64,
    wal_generation: DecimalU64,
    restore_base_commit: Option<DecimalU64>,
    authority_epoch: Option<Id>,
    source_lineage: SourceLineage,
    gateway: Option<GatewayStatus>,
}

impl PublishedRead {
    fn capture(store: &EngineStore, gateway: Option<&Gateway>) -> Self {
        Self::capture_lifecycle(store, gateway, store.lifecycle())
    }

    fn capture_lifecycle(
        store: &EngineStore,
        gateway: Option<&Gateway>,
        lifecycle: StoreLifecycle,
    ) -> Self {
        let checkpoint = store.checkpoint_generation();
        Self {
            state: store.pin_read_state(),
            instance_id: store.instance_id().clone(),
            lifecycle,
            options: store.options().clone(),
            recovery: store.recovery_report().clone(),
            producer_count: store.producer_count(),
            estimated_state_bytes: DecimalU64::new(store.published_state_budget_bytes_estimate()),
            active_wal_bytes: DecimalU64::new(store.published_active_wal_bytes()),
            checkpoint_cut: checkpoint.checkpoint.commit,
            checkpoint_profile: store.last_checkpoint_profile().cloned(),
            wal_data_syncs_by_width: store.data_sync_widths().map(DecimalU64::new),
            checkpoint_reserve: store.native_checkpoint_reserve_bytes(),
            wal_generation: checkpoint.wal.generation,
            restore_base_commit: store
                .restore_status()
                .map(|status| DecimalU64::new(status.commit)),
            authority_epoch: store
                .write_authority()
                .map(|authority| authority.epoch.clone()),
            source_lineage: SourceLineage::from_storage(
                store.restore_status(),
                store.write_authority(),
            ),
            gateway: gateway.map(|gateway| gateway.status(lifecycle)),
        }
    }

    fn reply(&self, run: &str, id: u64, body: impl Serialize) -> Reply {
        published_at(&self.instance_id, self.state.commit(), run, id, body)
    }

    fn read(
        &self,
        events: &Events,
        id: u64,
        route: Route,
        body: &[u8],
        progress: Option<&BuildProgress>,
    ) -> Result<Reply, Error> {
        let run = events.run_id();
        Ok(match route {
            Route::Ready if progress.is_some() => view_building(),
            Route::Ready if self.lifecycle != StoreLifecycle::Ready => Reply::error(
                StatusCode::SERVICE_UNAVAILABLE,
                "NOT_READY",
                "engine cannot admit writes",
                false,
            ),
            Route::Ready => self.reply(run, id, json!({"ready":true})),
            Route::Status => {
                let options = &self.options;
                let mut capabilities = vec![
                    "typed_json",
                    "durable_receipts",
                    "bounded_snapshot",
                    "ndjson_events",
                    "request_fingerprint",
                    "live_commit_trace",
                    "view_lifecycle",
                    "snapshot_paging",
                    "snapshot_lookup",
                    "snapshot_export",
                    crate::snapshot_export::LINEAGE_CAPABILITY,
                    crate::snapshot_export::DUAL_PROOF_CAPABILITY,
                    "view_summary",
                    "producer_slots",
                    "producer_slot_identity",
                    "source_inventory",
                    "source_key_capacity",
                    "table_inspection",
                    "table_paging",
                    "source_clock_details",
                    "source_progress",
                    "source_progress_check",
                    source_handoff::DETAILS_CAPABILITY,
                    crate::write_proof::CAPABILITY,
                    crate::snapshot_export::REPORT_PAIR_CAPABILITY,
                    crate::doctor::live::CAPABILITY,
                    "workspace_capacity",
                    crate::checkpoint_profile::CAPABILITY,
                    crate::writer_pressure::CAPABILITY,
                    crate::writer_pressure::SOURCE_CAPABILITY,
                    catalog_dependencies::CAPABILITY,
                    source_enrollment::CAPABILITY,
                    "left_join",
                    "counted_aggregates",
                    "fixed_decimal",
                    "timestamp_utc",
                ];
                if options.disk_state {
                    capabilities.push("disk_backed_base");
                } else {
                    capabilities.extend([
                        crate::snapshot_export::table_wire::CAPABILITY,
                        table_inspection::BOUND_STREAM_CAPABILITY,
                        table_inspection::BOUND_RANGE_CAPABILITY,
                        "ordered_sources",
                        "query_preview",
                        "source_batch_check",
                        "source_batch_report_impact",
                        "checked_source_submission",
                        transaction_check::CAPABILITY,
                        transaction_check::SLOT_CAPABILITY,
                        transaction_check::REPORT_CAPABILITY,
                        transaction_check::ROWS_CAPABILITY,
                        "source_watermarks",
                        source_control_check::CAPABILITY,
                        "source_key_inspection",
                        source_key::CAPACITY_CAPABILITY,
                        "tumbling_windows",
                        "window_source_retention",
                        "rolling_windows",
                        rolling_clock_check::CAPABILITY,
                        source_handoff::ROLLING_CAPABILITY,
                        "additive_schema_migration",
                        schema_migration_check::CAPABILITY,
                        "relationship_completeness",
                        "relationship_fanout",
                    ]);
                }
                if options.workspace_key.is_some() {
                    capabilities.push("encrypted_storage");
                }
                if options.group_commit {
                    capabilities.push("group_commit");
                }
                if self.gateway.is_some() {
                    capabilities.push("delivery_gateway");
                    capabilities.push("client_slots");
                    if self.authority_epoch.is_some() {
                        capabilities.push("reviewed_reapplication");
                        capabilities.push("reviewed_reapplication_outcomes");
                    }
                }
                let mut document = json!({
                    "api_major":1,
                    "view_build":progress,
                    "view_build_deadline_ms":VIEW_BUILD_TIME.as_millis().to_string(),
                    "lifecycle":lifecycle(self.lifecycle),
                    "write_lineage":self.source_lineage,
                    "capabilities":capabilities,
                    "event_cursor":events.cursor(self.state.commit()),
                    "limits":{
                        "request_bytes":1_048_576,
                        "max_batch_ops": options.limits.max_batch_ops.to_string(),
                        "max_state_bytes": options.limits.max_state_bytes.to_string(),
                        "max_staged_bytes": options.limits.max_staged_bytes.to_string(),
                        "max_wal_bytes": options.max_wal_bytes.to_string(),
                        "producer_slots": MAX_PRODUCERS,
                        "snapshot_page_rows": MAX_PAGE_ROWS.to_string(),
                        "snapshot_retained_bytes": SNAPSHOT_LEASE_BYTES.to_string(),
                        "snapshot_export_bytes": MAX_EXPORT_BYTES.to_string(),
                    },
                    "usage":{
                        "registered_producers":self.producer_count,
                        "estimated_state_bytes":self.estimated_state_bytes,
                        "active_wal_bytes":self.active_wal_bytes,
                    },
                    "checkpoint":{"cut": self.checkpoint_cut, "generation":self.wal_generation},
                    "replayed_frames":self.recovery.replayed_frames.to_string(),
                });
                if let Some(gateway) = &self.gateway {
                    document["delivery_gateway"] = json!(gateway);
                }
                if let Some(commit) = self.restore_base_commit {
                    document["restore_base_commit"] = json!(commit);
                }
                if let Some(epoch) = &self.authority_epoch {
                    document["authority_epoch"] = json!(epoch);
                }
                self.reply(run, id, document)
            }
            Route::CheckpointProfile => self.reply(run, id, json!({
                "checkpoint":{"cut":self.checkpoint_cut,"generation":self.wal_generation},
                "profile":self.checkpoint_profile.as_ref().map(crate::checkpoint_profile::Profile::from),
            })),
            Route::Diagnostics => {
                if !body.is_empty() {
                    let _: Empty = decode(body)?;
                }
                let recovery = &self.recovery;
                self.reply(run, id,
                json!({
                    "lifecycle":lifecycle(self.lifecycle),
                    "recovery":{"replayed_frames":recovery.replayed_frames.to_string(),"repaired_tail_bytes":recovery.repaired_tail_bytes.to_string()},
                }),
            )
            }
            Route::CatalogDependencies => {
                return self.catalog_dependencies(run, id, body);
            }
            Route::Catalog => {
                #[derive(Serialize)]
                struct Catalog<'a> {
                    operations: Vec<&'a Transition>,
                    views: Vec<CatalogView<'a>>,
                    tables: Vec<CatalogTable<'a>>,
                }
                #[derive(Serialize)]
                struct CatalogTable<'a> {
                    table_id: &'a Id,
                    schema_version: DecimalU64,
                    definition: TableDefinition,
                }
                #[derive(Serialize)]
                struct CatalogView<'a> {
                    view_id: &'a Id,
                    name: &'a Identifier,
                    sql: &'a str,
                    bound_table_ids: &'a [Id],
                    generation: DecimalU64,
                }
                let state = &self.state;
                let mut tables = Vec::new();
                for op in state.catalog_operations() {
                    if let Transition::Catalog(record) = op
                        && matches!(record.definition, CatalogDefinition::Table(_))
                    {
                        let table_id = &record.catalog_id;
                        let schema_version = state.table_schema_version(table_id)?;
                        if schema_version.get() > 1 {
                            tables.push(CatalogTable {
                                table_id,
                                schema_version,
                                definition: state.current_table_definition(table_id)?,
                            });
                        }
                    }
                }
                self.reply(
                    run,
                    id,
                    Catalog {
                        operations: state
                            .catalog_operations()
                            .filter(|op| matches!(op, Transition::Catalog(_)))
                            .collect(),
                        views: state
                            .catalog_views()
                            .map(|(view_id, definition, generation)| CatalogView {
                                view_id,
                                name: &definition.name,
                                sql: &definition.sql,
                                bound_table_ids: &definition.bound_table_ids,
                                generation: DecimalU64::new(generation),
                            })
                            .collect(),
                        tables,
                    },
                )
            }
            Route::RelationshipCompleteness => {
                let request: Relationship = decode(body)?;
                let result = request.check(&self.state, &self.options.limits)?;
                self.reply(run, id, result)
            }
            Route::RelationshipFanout => {
                let request: Relationship = decode(body)?;
                let result = request.fanout(&self.state, &self.options.limits)?;
                self.reply(run, id, result)
            }
            Route::TableInspection(table_id) => {
                return self.inspect_table(run, id, &table_id, body);
            }
            Route::Validate => {
                let input: SqlInput = decode(body)?;
                let database = self.state.database();
                let plan = sql::bind(&input.sql, database.catalog())?;
                let mut inputs = Vec::with_capacity(plan.inputs.len());
                let left_join = plan
                    .join
                    .as_ref()
                    .is_some_and(|join| join.kind == sql::JoinKind::Left);
                for input in &plan.inputs {
                    let rows = database.table_row_count(&input.id)? as u64;
                    inputs.push(QueryBuildInput {
                        table_id: Id::new(&input.id)?,
                        rows: DecimalU64::new(rows),
                    });
                }
                #[derive(Serialize)]
                struct Plan {
                    plan: sql::Plan,
                    build_preview: QueryBuildPreview,
                }
                self.reply(
                    run,
                    id,
                    Plan {
                        plan,
                        build_preview: QueryBuildPreview {
                            candidate_rows_upper_bound: query_candidate_rows(&inputs, left_join),
                            inputs,
                            max_work: DecimalU64::new(self.options.limits.max_work),
                            max_staged_bytes: DecimalU64::new(self.options.limits.max_staged_bytes),
                        },
                    },
                )
            }
            Route::Plan(view_id) => {
                #[derive(Serialize)]
                struct Plan<'a> {
                    plan: &'a sql::Plan,
                    view_id: Id,
                    generation: DecimalU64,
                }
                let plan = self.state.database().view_plan(view_id.as_str())?;
                let generation = self
                    .state
                    .database()
                    .snapshot_ref(view_id.as_str())?
                    .generation;
                self.reply(
                    run,
                    id,
                    Plan {
                        plan,
                        view_id,
                        generation: DecimalU64::new(generation),
                    },
                )
            }
            Route::Snapshot(view_id) => {
                let snapshot = self.state.database().snapshot_ref(view_id.as_str())?;
                if snapshot.result.rows().len() > 10_000 {
                    Reply::error(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "SNAPSHOT_LIMIT",
                        "complete result exceeds the snapshot row bound",
                        false,
                    )
                } else {
                    self.reply(
                        run,
                        id,
                        SnapshotDocument {
                            view_id: snapshot.view_id,
                            generation: DecimalU64::new(snapshot.generation),
                            columns: snapshot.columns,
                            rows: SnapshotRows(snapshot.result, snapshot.result.rows().len()),
                            event_cursor: events.cursor(snapshot.commit),
                        },
                    )
                }
            }
            Route::ProducerStatus(producer_id) => {
                let info = self.state.producer_status(&producer_id)?;
                self.reply(run, id,
                json!({
                    "producer_id":producer_id,"high_water_sequence":info.high_water_sequence.to_string(),
                    "latest_request_sha256":info.latest_request_sha256,"latest_receipt":info.latest_receipt,
                }),
            )
            }
            Route::ProducerSlots => self.reply(
                run,
                id,
                json!({"producers": self.state.producer_inventory().collect::<Vec<_>>()}),
            ),
            Route::ProducerSlotStatus(key) => {
                let producer_id = self.state.slot_producer(key)?;
                let info = self.state.producer_status_in_slot(key)?;
                self.reply(run, id, json!({"key": key, "producer_id": producer_id,"high_water_sequence": info.high_water_sequence.to_string(),
                    "latest_request_sha256": info.latest_request_sha256, "latest_receipt": info.latest_receipt}))
            }
            Route::CheckWriteProof => {
                let proof = crate::write_proof::WriteProof::parse(body)?;
                proof.verify(&self.instance_id, &self.source_lineage, &self.state)?;
                self.reply(run, id, json!({"state":"retained","proof":proof}))
            }
            Route::Sources {
                clocks: include_clocks,
                rolling,
                key_capacity,
            } => {
                if rolling && self.options.disk_state {
                    return Err(source_handoff::rolling_unavailable());
                }
                #[derive(Serialize)]
                struct Inventory<'a> {
                    lineage: &'a SourceLineage,
                    sources: Vec<SourceInventoryEntry<'a>>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    clocks: Option<Vec<InventoryClock<'a>>>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    rolling_clocks: Option<Vec<PublishedRollingClock>>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    key_capacity: Option<Vec<SourceKeyCapacity<'a>>>,
                }
                #[derive(Serialize)]
                struct InventoryClock<'a> {
                    source_id: &'a Id,
                    clock: SourceClock,
                }
                let sources = self.state.source_inventory()?;
                let clocks = include_clocks
                    .then(|| {
                        sources
                            .iter()
                            .map(|source| {
                                Ok(InventoryClock {
                                    source_id: source.source_id,
                                    clock: self.state.source_clock(source.source_id)?,
                                })
                            })
                            .collect::<rowvane_core::Result<_>>()
                    })
                    .transpose()?;
                let rolling_clocks = rolling
                    .then(|| {
                        let ids = sources
                            .iter()
                            .filter(|source| source.retention == SourceRetention::KeepRows)
                            .map(|source| source.source_id);
                        PublishedRollingClock::capture(ids, |source| {
                            self.state.source_rolling_clock(source)
                        })
                    })
                    .transpose()?;
                self.reply(
                    run,
                    id,
                    Inventory {
                        lineage: &self.source_lineage,
                        sources,
                        clocks,
                        rolling_clocks,
                        key_capacity: key_capacity.then(|| self.state.source_key_capacities()).transpose()?,
                    },
                )
            }
            Route::CheckSourceEnrollment => source_enrollment::read(self, run, id, body)?,
            Route::SourceClocks(source_id) => {
                self.reply(run, id, self.state.source_clock_details(&source_id)?)
            }
            Route::SourceStatus {
                source_id,
                partition,
            } => {
                let info = self.state.source_status(&source_id, partition)?;
                self.reply(run, id, info)
            }
            Route::SourceKey(source_id) => {
                return self.inspect_source_key(run, id, &source_id, body);
            }
            Route::SourceKeyCapacityProjection(source_id) => {
                return self.project_source_key_capacity(run, id, &source_id, body);
            }
            Route::RequestFingerprint => {
                let (producer_id, sequence, request) = transaction_request(body)?;
                self.reply(
                    run,
                    id,
                    json!({
                        "producer_id":producer_id, "sequence":sequence, "request_encoding":"1",
                        "request_sha256":rowvane_core::durable::request_sha256(&request)?,
                    }),
                )
            }
            _ => unreachable!("published roots only answer read routes"),
        })
    }
}

#[derive(Serialize)]
struct SnapshotDocument<'a> {
    view_id: &'a str,
    generation: DecimalU64,
    columns: &'a [Column],
    rows: SnapshotRows<'a>,
    event_cursor: Cursor<'a>,
}

struct SnapshotRows<'a>(&'a Relation, usize);

#[derive(Serialize)]
struct BagRow<'a> {
    values: &'a Row,
    multiplicity: String,
}

impl Serialize for SnapshotRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let length = self.1.min(self.0.rows().len());
        let mut seq = serializer.serialize_seq(Some(length))?;
        for (values, multiplicity) in self.0.rows().iter().take(length) {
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
            match receipt {
                DurableReceipt::Data(data) => fields["receipt"] = json!(data),
                DurableReceipt::ProducerSlot(slot) => fields["receipt"] = json!(slot),
                DurableReceipt::Source(source) => fields["receipt"] = json!(source),
                DurableReceipt::SourceControl(control) | DurableReceipt::RollingClock(control) => {
                    fields["receipt"] = json!(control);
                }
                DurableReceipt::SchemaMigration(migration) => fields["receipt"] = json!(migration),
                _ => {}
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
        "consult the write status or retry the exact same request",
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

fn view_outcome_unknown() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "OUTCOME_UNKNOWN",
        "retry the same view operation and request body",
        true,
    )
}

fn gateway_outcome_unknown() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "OUTCOME_UNKNOWN",
        "look up or retry the same gateway operation",
        true,
    )
}

pub(crate) fn view_building() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "VIEW_BUILDING",
        "a view build has paused writes",
        true,
    )
}

pub(crate) fn engine_error(e: Error) -> Reply {
    let (status, message, retryable) = match e.code.as_str() {
        "UNKNOWN_VIEW"
        | "UNKNOWN_PRODUCER"
        | "UNKNOWN_TABLE"
        | "UNKNOWN_SOURCE"
        | "SOURCE_PARTITION"
        | "CLIENT_NOT_FOUND"
        | "SUBMISSION_NOT_FOUND"
        | "REAPPLICATION_NOT_FOUND" => (
            StatusCode::NOT_FOUND,
            "the requested object was not found",
            false,
        ),
        "SNAPSHOT_EXPIRED" => (
            StatusCode::GONE,
            "the snapshot lease expired or was released",
            false,
        ),
        "SNAPSHOT_LEASE_LIMIT" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "snapshot count or retained bytes reached the limit",
            true,
        ),
        "RESPONSE_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "the complete page schema or a single row exceeds the byte limit",
            false,
        ),
        "EXPORT_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "snapshot export exceeds the output byte limit",
            false,
        ),
        "TABLE_EXPORT_LIMIT" | "TABLE_PIN_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "the table exceeds the row or retained byte limit for a pinned export",
            false,
        ),
        "TABLE_EXPORT_UNSUPPORTED_STORAGE" => (
            StatusCode::CONFLICT,
            "CSV transfer requires a memory-backed table",
            false,
        ),
        "COMPLETENESS_LIMIT" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "relationship exceeds the bounded scan",
            false,
        ),
        "CATALOG_DEPENDENCIES_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace before describing its catalog dependencies again",
            false,
        ),
        "SCHEMA_MIGRATION_CHECK_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace before checking the column addition again",
            false,
        ),
        "TABLE_NOT_FOUND" | "VIEW_NOT_FOUND" => (
            StatusCode::NOT_FOUND,
            "no catalog entry matches the selection",
            false,
        ),
        "TABLE_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace to inspect the current published cut",
            false,
        ),
        "SOURCE_KEY_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace before inspecting the source key again",
            false,
        ),
        "SOURCE_BATCH_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace before checking the source batch again",
            false,
        ),
        "TRANSACTION_CHECK_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace before checking the transaction again",
            false,
        ),
        "WRITE_PROOF_MISMATCH" => (
            StatusCode::CONFLICT,
            "the exact write receipt is no longer retained on this workspace branch",
            false,
        ),
        "SOURCE_HANDOFF_MISMATCH" => (
            StatusCode::CONFLICT,
            "the source proof does not match the live workspace and progress",
            false,
        ),
        "VIEW_GENERATION_CHANGED" => (
            StatusCode::CONFLICT,
            "the saved view generation differs from the requested generation",
            false,
        ),
        "WRITE_PROOF_INPUT" => (
            StatusCode::BAD_REQUEST,
            "provide a valid version 1 proof from prepare-write-proof",
            false,
        ),
        "SOURCE_ENROLLMENT_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace before checking source enrollment again",
            false,
        ),
        "SOURCE_ENROLLMENT_INPUT" => (
            StatusCode::BAD_REQUEST,
            "choose unique source and table IDs with accurate planned table status",
            false,
        ),
        "SOURCE_WAIT_INPUT" => (
            StatusCode::BAD_REQUEST,
            "provide a valid RowVane source requirements document",
            false,
        ),
        "SOURCE_WAIT_LINEAGE_CHANGED" | "SOURCE_WAIT_EPOCH_CHANGED" | "WORKSPACE_CHANGED" => (
            StatusCode::CONFLICT,
            "the source requirements differ from the checked workspace or source epoch",
            false,
        ),
        "SOURCE_PROGRESS_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "the checked source progress report exceeds the byte limit",
            false,
        ),
        "SOURCE_BATCH_CHECK_BUSY"
        | "TRANSACTION_CHECK_BUSY"
        | "SCHEMA_MIGRATION_CHECK_BUSY"
        | "ROLLING_CLOCK_CHECK_BUSY"
        | "SOURCE_CONTROL_CHECK_BUSY" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "another bounded evaluation is running",
            true,
        ),
        "SCHEMA_MIGRATION_CHECK_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "the column addition exceeded the read-only check budget",
            false,
        ),
        "SOURCE_BATCH_CHECK_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "source batch exceeds the check budget",
            false,
        ),
        "TRANSACTION_CHECK_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "transaction exceeds the check budget",
            false,
        ),
        "ROLLING_CLOCK_CHECK_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "rolling clock exceeds the check budget",
            false,
        ),
        "SOURCE_CONTROL_CHECK_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "source control exceeds the check budget",
            false,
        ),
        "ROLLING_CLOCK_CHECK_CUT_CHANGED"
        | "SOURCE_CONTROL_CHECK_CUT_CHANGED"
        | "SOURCE_CONTROL_CHECK_AUTHORITY_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace to check the current published cut",
            false,
        ),
        "TRANSACTION_CHECK_UNSUPPORTED" => (
            StatusCode::BAD_REQUEST,
            "transaction checks require memory-backed base rows",
            false,
        ),
        "SOURCE_BATCH_CHECK_UNSUPPORTED" => (
            StatusCode::BAD_REQUEST,
            "source batch checks require memory-backed base rows",
            false,
        ),
        "SOURCE_REVISIONS_UNAVAILABLE" => (
            StatusCode::BAD_REQUEST,
            "per-key revision inspection requires a versioned source",
            false,
        ),
        "SOURCE_KEY_TYPE" => (
            StatusCode::BAD_REQUEST,
            "use the source table's exact non-null primary key type",
            false,
        ),
        "QUERY_CUT_CHANGED" => (
            StatusCode::CONFLICT,
            "refresh the workspace to preview the current published cut",
            false,
        ),
        "QUERY_PREVIEW_BUSY" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "a query preview is already running",
            true,
        ),
        "QUERY_PREVIEW_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "query exceeds the input or evaluation limit for preview",
            false,
        ),
        "QUERY_PREVIEW_UNSUPPORTED" => (
            StatusCode::BAD_REQUEST,
            "preview supports ordinary SELECT queries over in-memory tables",
            false,
        ),
        "TABLE_KEY_TYPE" => (
            StatusCode::BAD_REQUEST,
            "use an exact, non-null key with the table's primary key type",
            false,
        ),
        "SNAPSHOT_LOOKUP_KEY" => (
            StatusCode::BAD_REQUEST,
            "use a non-null INT64 or TEXT value matching the first result column",
            false,
        ),
        "GATEWAY_BODY_LIMIT" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "canonical submission exceeds the gateway byte limit",
            false,
        ),
        "GATEWAY_QUEUE_FULL" | "CLIENT_LIMIT" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "gateway client or pending body capacity reached",
            true,
        ),
        "GATEWAY_STORAGE" | "GATEWAY_FORMAT" | "GATEWAY_FAULTED" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "gateway delivery requires recovery",
            false,
        ),
        "GATEWAY_PRODUCER_RESERVED" => (
            StatusCode::CONFLICT,
            "the delivery gateway owns this producer",
            false,
        ),
        "SEQUENCE_GAP"
        | "SEQUENCE_EXPIRED"
        | "IDEMPOTENCY_CONFLICT"
        | "GATEWAY_IDEMPOTENCY_CONFLICT"
        | "REAPPLICATION_CONFLICT"
        | "REAPPLICATION_MISMATCH"
        | "CLIENT_GENERATION_STALE"
        | "CLIENT_SEQUENCE_GAP"
        | "CLIENT_SEQUENCE_STALE"
        | "CLIENT_SUBMISSION_PENDING"
        | "CLIENT_SLOT_VACANT"
        | "CLIENT_SLOT_OCCUPIED"
        | "CLIENT_RECEIPT_CHANGED"
        | "PRODUCER_GENERATION_STALE"
        | "PRODUCER_GENERATION_REQUIRED"
        | "PRODUCER_SLOT_VACANT"
        | "PRODUCER_SLOT_OCCUPIED"
        | "PRODUCER_SLOT_OPERATION_CONFLICT"
        | "PRODUCER_RECEIPT_CHANGED"
        | "PRODUCER_RESERVED"
        | "SOURCE_REGISTRATION_CONFLICT"
        | "SOURCE_OWNS_TABLE"
        | "SOURCE_EPOCH_STALE"
        | "SOURCE_OFFSET_CONFLICT"
        | "SOURCE_OFFSET_EXPIRED"
        | "SOURCE_OFFSET_GAP"
        | "SOURCE_REVISION_CONFLICT"
        | "SOURCE_CONTROL_CONFLICT"
        | "SOURCE_CONTROL_EXPIRED"
        | "SOURCE_CONTROL_GAP"
        | "SOURCE_PARTITION_ENDED"
        | "WATERMARK_REGRESSION"
        | "WINDOW_FINAL"
        | "WINDOW_SOURCE_REQUIRED"
        | "WINDOW_ONLY_SOURCE"
        | "WINDOW_RETENTION_INCOMPATIBLE"
        | "ROLLING_CLOCK_REQUIRED"
        | "ROLLING_CLOCK_CONFLICT"
        | "ROLLING_CLOCK_SEQUENCE"
        | "ROLLING_CLOCK_REGRESSION"
        | "WINDOW_EXPIRED"
        | "WINDOW_FUTURE_LIMIT"
        | "SCHEMA_VERSION_STALE"
        | "MIGRATION_CONFLICT"
        | "SOURCE_RETIRED_KEY"
        | "VIEW_GENERATION_STALE"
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
        "VIEW_BUILD_CANCELLED" | "VIEW_BUILD_TIMEOUT" => (
            StatusCode::REQUEST_TIMEOUT,
            "the view operation ended before append",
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
        "MIGRATION_GATEWAY_PENDING" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "resolve earlier gateway delivery before retrying the migration",
            true,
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
        "SOURCE_LIMIT" | "SOURCE_KEY_LIMIT" => (
            StatusCode::INSUFFICIENT_STORAGE,
            "the source capacity is full",
            false,
        ),
        "SOURCE_OWNERSHIP_CONFLICT" => (
            StatusCode::CONFLICT,
            "source needs an unclaimed empty table",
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

    #[test]
    fn proof_check_reads_the_published_root_with_a_full_writer_mailbox() {
        let access = EngineAccess::default();
        let (sender, mut receiver) = mpsc::channel(1);
        let command = |id, route| Envelope {
            writer_enqueued: None,
            id,
            lifecycle: None,
            route,
            body: Bytes::new(),
            body_budget: None,
            reply_budget: None,
            reply: oneshot::channel().0,
        };
        assert!(matches!(
            access.admit(&sender, command(1, Route::Submit)),
            Ok(None)
        ));
        assert!(
            matches!(access.admit(&sender, command(2, Route::CheckWriteProof)), Ok(Some(read)) if read.id == 2)
        );
        assert_eq!(receiver.try_recv().unwrap().id, 1);
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn writer_pressure_bypasses_a_saturated_mailbox_during_checkpoint() {
        use rowvane_core::storage::CheckpointPoint;

        let root = Root::new();
        let instance = Id::new("a4d74606-6f8a-40cd-917a-d025707b69aa").unwrap();
        let run = "a4d74606-6f8a-40cd-917a-d025707b69ab";
        let mut store =
            EngineStore::initialize(root.0.join("data"), instance, StoreOptions::default())
                .unwrap();
        assert!(matches!(
            store.register_producer(
                Id::new("a4d74606-6f8a-40cd-917a-d025707b69ac").unwrap(),
                RegistrationDefinition {
                    label: "checkpoint pressure fixture".into()
                }
            ),
            CommitOutcome::Committed(_)
        ));
        let (entered, inside) = channel::sync_channel(1);
        let (release, paused) = channel::sync_channel(1);
        store.set_checkpoint_observer(move |point, _| {
            if point == CheckpointPoint::Frozen {
                entered.send(()).unwrap();
                paused.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        });
        let task = start(move || Ok(store), run.into(), None, None).unwrap();
        let command = |id, route| Envelope {
            writer_enqueued: None,
            id,
            lifecycle: None,
            route,
            body: Bytes::new(),
            body_budget: None,
            reply_budget: None,
            reply: oneshot::channel().0,
        };
        assert!(matches!(
            task.access
                .admit(&task.commands, command(1, Route::Checkpoint)),
            Ok(None)
        ));
        inside.recv_timeout(Duration::from_secs(5)).unwrap();
        for id in 2..34 {
            let route = if id % 2 == 0 {
                Route::SubmitSource
            } else if id == 3 {
                Route::ProducerSlotSubmit
            } else {
                Route::Submit
            };
            assert!(matches!(
                task.access.admit(&task.commands, command(id, route)),
                Ok(None)
            ));
        }
        assert!(matches!(
            task.access
                .admit(&task.commands, command(34, Route::Submit)),
            Err(AdmissionError::Full)
        ));
        assert!(matches!(
            task.access
                .admit(&task.commands, command(35, Route::Checkpoint)),
            Err(AdmissionError::Full)
        ));
        assert!(matches!(
            task.access
                .admit(&task.commands, command(38, Route::SubmitSource)),
            Err(AdmissionError::Full)
        ));
        assert!(matches!(
            task.access
                .admit(&task.commands, command(39, Route::CheckSourceBatch)),
            Ok(Some(_))
        ));
        let scope =
            || Route::parse(&Method::GET, "/api/v1/admin/writer-pressure?sources=yes").unwrap();
        let observation = task
            .access
            .admit(&task.commands, command(36, scope()))
            .ok()
            .flatten()
            .unwrap();
        let (status, body) = task.access.read(observation).0.into_parts(36);
        assert_eq!(status, StatusCode::OK);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["run_id"], run);
        assert_eq!(body["published_commit"], "1");
        assert_eq!(body["direct_queue"]["admitted"], "16");
        assert_eq!(body["direct_queue"]["refused_full"], "1");
        assert_eq!(body["direct_queue"]["waiting"], "16");
        assert_eq!(body["direct_queue"]["max_wait_micros"], Value::Null);
        assert_eq!(body["source_queue"]["attempted"], "17");
        assert_eq!(body["source_queue"]["admitted"], "16");
        assert_eq!(body["source_queue"]["refused_full"], "1");
        assert_eq!(body["source_queue"]["waiting"], "16");
        assert_eq!(body["source_queue"]["began"], "0");
        assert_eq!(body["source_queue"]["max_wait_micros"], Value::Null);
        release.send(()).unwrap();
        drop(task.commands);
        task.thread.join().unwrap();
        let (status, data) = task.access.read(command(37, scope())).0.into_parts(37);
        assert_eq!(status, StatusCode::OK);
        let drained: Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(drained["direct_queue"]["waiting"], "0");
        assert_eq!(drained["direct_queue"]["peak_waiting"], "16");
        assert!(drained["direct_queue"]["max_wait_micros"].is_string());
        assert_eq!(drained["source_queue"]["waiting"], "0");
        assert_eq!(drained["source_queue"]["peak_waiting"], "16");
        assert_eq!(drained["source_queue"]["began"], "16");
        assert_eq!(drained["source_queue"]["attempted"], "17");
        assert_eq!(drained["published_commit"], body["published_commit"]);
        assert_eq!(
            drained["wal_data_syncs_by_width"],
            body["wal_data_syncs_by_width"]
        );
    }

    #[test]
    fn writer_pressure_holds_the_published_cut_until_the_queue_is_sampled() {
        let root = Root::new();
        let instance = Id::new("a4d74606-6f8a-40cd-917a-d025707b69aa").unwrap();
        let run = "a4d74606-6f8a-40cd-917a-d025707b69ab";
        let store = EngineStore::initialize(
            root.0.join("data"),
            instance.clone(),
            StoreOptions::default(),
        )
        .unwrap();
        let events = Arc::new(Events::new(0, run.into(), instance));
        let access = Arc::new(EngineAccess::default());
        access.refresh(&store, &events, false, None, || {});
        let mut queues = access.writer_queues.lock().unwrap();
        let read_access = access.clone();
        let read = thread::spawn(move || {
            read_access.read(Envelope {
                id: 1,
                route: Route::WriterPressure,
                lifecycle: None,
                body: Bytes::new(),
                body_budget: None,
                reply_budget: None,
                reply: oneshot::channel().0,
                writer_enqueued: None,
            })
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut cut_held = false;
        while Instant::now() < deadline {
            if access.published.try_write().is_err() {
                cut_held = true;
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        queues.direct.admitted();
        queues.sources.admitted();
        drop(queues);
        let (status, body) = read.join().unwrap().0.into_parts(1);
        assert_eq!(status, StatusCode::OK);
        assert!(
            cut_held,
            "the snapshot could publish between sampling counters and recording its cut"
        );
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["direct_queue"]["waiting"], "1");
        assert_eq!(body["published_commit"], "0");
    }

    #[test]
    fn catalog_checks_read_the_published_cut_while_a_writer_is_held() {
        let root = Root::new();
        let data = root.0.join("data");
        let instance = Id::new("6c574d76-6204-4d38-8a41-265caafd4140").unwrap();
        let table = Id::new("6c574d76-6204-4d38-8a41-265caafd4141").unwrap();
        let run = "6c574d76-6204-4d38-8a41-265caafd4142";
        let producer = "6c574d76-6204-4d38-8a41-265caafd4143";
        let mut store =
            EngineStore::initialize(data, instance.clone(), StoreOptions::default()).unwrap();
        let definition = serde_json::from_value(json!({
            "name":"items","primary_key_column_id":"6c574d76-6204-4d38-8a41-265caafd4144",
            "columns":[{"column_id":"6c574d76-6204-4d38-8a41-265caafd4144","name":"id","type":"int64","nullable":false}],
        })).unwrap();
        assert!(matches!(
            store.create_table(table.clone(), definition),
            CommitOutcome::Committed(_)
        ));
        let (staged, wait_for_stage) = channel::channel();
        let (release, wait_for_release) = channel::channel();
        store.set_observer(move |point, _| {
            if point == CommitPoint::BeforeAppend {
                staged.send(()).unwrap();
                let _ = wait_for_release.recv_timeout(Duration::from_secs(5));
            }
        });
        let task = start(move || Ok(store), run.into(), None, None).unwrap();
        let command = |id, route, body: Value| {
            let (reply, receive) = oneshot::channel();
            (
                Envelope {
                    writer_enqueued: None,
                    id,
                    route,
                    lifecycle: None,
                    body: Bytes::from(body.to_string()),
                    body_budget: None,
                    reply_budget: None,
                    reply,
                },
                receive,
            )
        };
        let (write, pending) = command(
            1,
            Route::RegisterProducer,
            json!({
                "producer_id":producer,"definition":{"label":"held writer"},
            }),
        );
        assert!(matches!(task.access.admit(&task.commands, write), Ok(None)));
        wait_for_stage.recv_timeout(Duration::from_secs(5)).unwrap();
        let (read, _) = command(
            2,
            Route::CatalogDependencies,
            json!({
                "expected":{"instance_id":instance,"run_id":run,"published_commit":"1"},
                "target":{"kind":"table","selector":{"by":"id","id":table}},
            }),
        );
        let Ok(Some(direct)) = task.access.admit(&task.commands, read) else {
            release.send(()).unwrap();
            panic!("dependency inspection queued behind the held writer");
        };
        let (reply, _) = task.access.read(direct);
        let (code, bytes) = reply.into_parts(2);
        assert_eq!(code, StatusCode::OK);
        let report: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(report["published_commit"], "1");
        assert_eq!(report["table"]["table_id"], table.as_str());
        assert_eq!(report["views"], json!([]));

        let migration = json!({
            "expected":{"instance_id":instance,"run_id":run,"published_commit":"1"},
            "request":{
                "operation_id":"6c574d76-6204-4d38-8a41-265caafd4145","table_id":table,"expected_schema_version":"1",
                "column":{"column_id":"6c574d76-6204-4d38-8a41-265caafd4146","name":"flag","type":"bool","nullable":true},
            },
        });
        let read_migration = |id| {
            let (read, _) = command(id, Route::CheckAddColumn, migration.clone());
            let Ok(Some(direct)) = task.access.admit(&task.commands, read) else {
                panic!("column addition check queued behind the held writer");
            };
            let (reply, _) = task.access.read(direct);
            let (code, bytes) = reply.into_parts(id);
            (code, serde_json::from_slice::<Value>(&bytes).unwrap())
        };
        let (code, report) = read_migration(3);
        assert_eq!(code, StatusCode::OK);
        assert_eq!(report["state"], "would_commit");
        assert_eq!(report["published_commit"], "1");
        assert_eq!(report["proposed_schema_version"], "2");
        {
            let _evaluation = task.access.read_evaluation.lock().unwrap();
            let (code, report) = read_migration(4);
            assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(report["error"]["code"], "SCHEMA_MIGRATION_CHECK_BUSY");
        }
        release.send(()).unwrap();
        let (reply, _) = pending.blocking_recv().unwrap();
        assert_eq!(reply.into_parts(1).0, StatusCode::OK);
        drop(task.commands);
        task.thread.join().unwrap();
    }

    #[test]
    fn lifecycle_reservation_orders_earlier_work_and_checks_the_queued_deadline() {
        let access = EngineAccess::default();
        let (sender, mut receiver) = mpsc::channel(2);
        let command = |id, route: Route, body: &[u8]| Envelope {
            writer_enqueued: None,
            id,
            lifecycle: route.catalog_request(body).ok().unwrap(),
            route,
            body: Bytes::copy_from_slice(body),
            body_budget: None,
            reply_budget: None,
            reply: oneshot::channel().0,
        };
        let operation = br#"{"operation_id":"11111111-1111-4111-8111-111111111111","view_id":"22222222-2222-4222-8222-222222222222","name":"items","sql":"SELECT id FROM items","expected_commit":null}"#;
        assert!(matches!(
            access.admit(&sender, command(0, Route::CheckSourceProgress, b"{}")),
            Ok(Some(read)) if read.id == 0
        ));
        assert!(matches!(
            access.admit(&sender, command(1, Route::Submit, b"{}")),
            Ok(None)
        ));
        assert!(matches!(
            access.admit(&sender, command(2, Route::BuildView, operation)),
            Ok(None)
        ));
        assert!(matches!(
            access.admit(&sender, command(3, Route::Checkpoint, b"{}")),
            Err(AdmissionError::Building)
        ));
        assert!(matches!(
            access.admit(&sender, command(4, Route::BuildView, operation)),
            Err(AdmissionError::Building)
        ));
        assert!(
            matches!(access.admit(&sender, command(5, Route::Status, b"")), Ok(Some(read)) if read.id == 5)
        );
        assert!(matches!(
            access.admit(&sender, command(6, Route::CheckSourceProgress, b"{}")),
            Ok(Some(read)) if read.id == 6
        ));
        assert_eq!(receiver.try_recv().unwrap().id, 1);
        assert_eq!(receiver.try_recv().unwrap().id, 2);
        assert!(receiver.try_recv().is_err());
        assert_eq!(
            access.active.lock().unwrap().as_ref().unwrap().phase,
            "queued"
        );
        access.begin();
        assert_eq!(
            access
                .check_build(LifecycleCheck::BeforeAppend, true)
                .unwrap_err()
                .code,
            "VIEW_BUILD_CANCELLED"
        );
        access.active.lock().unwrap().as_mut().unwrap().started = Instant::now() - VIEW_BUILD_TIME;
        assert_eq!(
            access
                .check_build(LifecycleCheck::BeforeAppend, false)
                .unwrap_err()
                .code,
            "VIEW_BUILD_TIMEOUT"
        );
        assert_eq!(
            access.active.lock().unwrap().as_ref().unwrap().phase,
            "building"
        );
        let root = Root::new();
        let mut store = EngineStore::initialize(
            root.0.join("data"),
            Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap(),
            StoreOptions::default(),
        )
        .unwrap();
        store.set_observer(|_, _| panic!("expired request reached coordinator staging"));
        let events = Events::new(
            store.published_commit(),
            "run".into(),
            store.instance_id().clone(),
        );
        let request = Route::BuildView
            .catalog_request(operation)
            .ok()
            .flatten()
            .unwrap();
        let (reply, receipt) = execute_lifecycle(&mut store, &events, 2, request, |point| {
            access.check_build(point, false)
        });
        assert!(receipt.is_none());
        let (_, bytes) = reply.into_parts(2);
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "VIEW_BUILD_TIMEOUT");
        assert_eq!(store.published_commit(), 0);
    }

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
    fn migration_drains_an_earlier_accepted_gateway_submission_with_the_old_schema() {
        use rowvane_core::durable::{StoredColumn, request_sha256};
        use std::os::unix::fs::DirBuilderExt;

        let root = Root::new();
        let id = |value| Id::new(value).unwrap();
        let table = id("77660000-0000-4000-8000-000000000020");
        let primary = id("77660000-0000-4000-8000-000000000021");
        let instance = id("77660000-0000-4000-8000-000000000022");
        let ident = |value| Identifier::new(value, false).unwrap();
        let mut store = EngineStore::initialize(
            root.0.join("data"),
            instance.clone(),
            StoreOptions::default(),
        )
        .unwrap();
        assert!(matches!(
            store.create_table(
                table.clone(),
                TableDefinition {
                    name: ident("facts"),
                    primary_key_column_id: primary.clone(),
                    columns: vec![StoredColumn {
                        column_id: primary,
                        name: ident("id"),
                        data_type: rowvane_core::DataType::Int64,
                        nullable: false
                    }],
                }
            ),
            CommitOutcome::Committed(_)
        ));
        let path = root.0.join("gateway");
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        let directory = GatewayDirectory::open(&path).unwrap();
        let mut gateway = Gateway::open_bound(&directory, &mut store, None).unwrap();
        let client = gateway.execute(GatewayRoute::Register,
            br#"{"operation_id":"77660000-0000-4000-8000-000000000023","label":"migration ordering"}"#,
            StoreLifecycle::Ready).unwrap();
        let slot = client["slot"].as_str().unwrap().parse().unwrap();
        let operations = vec![Mutation::Insert {
            table_id: table.as_str().into(),
            row: vec![rowvane_core::Value::Int64(Some(1))],
        }];
        let fingerprint = request_sha256(&Request {
            expected_commit: None,
            operations: operations.clone(),
            schema_versions: Default::default(),
        })
        .unwrap();
        let pending = json!({
            "generation":client["generation"], "sequence":"1",
            "submission_id":"77660000-0000-4000-8000-000000000024",
            "sha256":fingerprint,"expected_commit":null,"mutations":operations,
        });
        let accepted = gateway
            .execute(
                GatewayRoute::Submit(slot),
                pending.to_string().as_bytes(),
                StoreLifecycle::Ready,
            )
            .unwrap();
        assert_eq!(accepted["state"], "accepted");
        assert!(store.base_snapshot().unwrap()[0].rows.is_empty());

        let before = store.published_commit();
        let events = Arc::new(Events::new(before, "run".into(), instance));
        let writer = EngineAccess::default();
        let (sender, mut receiver) = mpsc::channel(1);
        let (reply, _response) = oneshot::channel();
        let route = Route::AddColumn;
        let body = Bytes::from(json!({
            "table_id":table,"operation_id":"77660000-0000-4000-8000-000000000025","expected_schema_version":"1",
            "column":{"column_id":"77660000-0000-4000-8000-000000000026","name":"note","type":"text","nullable":true},
        }).to_string());
        let lifecycle = route.catalog_request(&body).ok().flatten();
        assert!(matches!(
            writer.admit(
                &sender,
                Envelope {
                    writer_enqueued: None,
                    id: 1,
                    route,
                    lifecycle,
                    body,
                    body_budget: None,
                    reply_budget: None,
                    reply,
                }
            ),
            Ok(None)
        ));
        writer.begin();
        drain_for_migration(&writer, &mut store, &mut gateway, &events, || false).unwrap();
        assert_eq!(store.published_commit(), before + 1);
        let request = receiver.try_recv().unwrap().lifecycle.unwrap();
        let (result, _) = execute_lifecycle(&mut store, &events, 1, request, |point| {
            writer.check_build(point, false)
        });
        assert_eq!(result.into_parts(1).0, StatusCode::OK);
        assert_eq!(store.published_commit(), before + 2);
        assert_eq!(
            store.base_snapshot().unwrap()[0].rows,
            [vec![
                rowvane_core::Value::Int64(Some(1)),
                rowvane_core::Value::Text(None)
            ]]
        );
        let terminal = gateway
            .execute(GatewayRoute::Client(slot), b"", StoreLifecycle::Ready)
            .unwrap();
        assert_eq!(terminal["latest"]["state"], "engine_committed");
    }

    #[tokio::test]
    async fn subscribers_wait_until_a_committed_cursor_can_be_served() {
        use http_body_util::BodyExt;
        use tokio::sync::Semaphore;
        let root = Root::new();
        let data = root.0.join("data");
        let instance = Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap();
        let mut store = EngineStore::initialize(&data, instance, StoreOptions::default()).unwrap();
        let (published, installed) = oneshot::channel();
        let mut published = Some(published);
        store.set_observer(move |point, _| {
            if point == CommitPoint::Published
                && let Some(published) = published.take()
            {
                published.send(()).unwrap();
            }
        });
        let mut task = start(move || Ok(store), "run".into(), None, None).unwrap();
        let events = loop {
            if let Startup::Open(events) = &*task.startup.borrow() {
                break events.clone();
            }
            task.startup.changed().await.unwrap();
        };
        let mut stream = events
            .subscribe(
                "run_id=run&after=0",
                Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            )
            .unwrap();
        let (reply, response) = oneshot::channel();
        let reader_access = task.access.clone();
        let (reading, reader_ready) = oneshot::channel();
        let (release, release_reader) = channel::channel();
        let reader = thread::spawn(move || {
            let read = reader_access.published.read().unwrap();
            assert_eq!(read.as_ref().unwrap().0.state.commit(), 0);
            reading.send(()).unwrap();
            release_reader.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        reader_ready.await.unwrap();
        assert!(task.commands.try_send(Envelope {
            writer_enqueued: None,
            id: 1, route: Route::RegisterProducer, lifecycle: None,
            body: Bytes::from_static(br#"{"producer_id":"22222222-2222-4222-8222-222222222222","definition":{"label":"writer"}}"#),
            body_budget: None, reply_budget: None, reply,
        }).is_ok());
        tokio::time::timeout(Duration::from_secs(2), installed)
            .await
            .unwrap()
            .unwrap();
        let leaked = tokio::time::timeout(Duration::from_millis(120), stream.frame())
            .await
            .is_ok();
        release.send(()).unwrap();
        reader.join().unwrap();
        let (reply, _) = tokio::time::timeout(Duration::from_secs(2), response)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.into_parts(1).0, StatusCode::OK);
        assert!(
            !leaked,
            "event advertised a cursor while reads could still observe the old cut"
        );
        assert_eq!(
            task.access
                .published
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .0
                .state
                .commit(),
            1
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(2), stream.frame())
                .await
                .unwrap()
                .is_some()
        );
        drop(task.commands);
        task.thread.join().unwrap();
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
            None,
            None,
        )
        .unwrap();
        let (reply, response) = oneshot::channel();
        let producer = "3cb75afa-9b8f-44be-9b80-4a4384978a5a";
        mailbox
            .try_send(Envelope {
                writer_enqueued: None,
                lifecycle: None,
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
                    writer_enqueued: None,
                    lifecycle: None,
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

    #[tokio::test]
    async fn enabled_group_commit_shares_sync_and_publishes_each_transaction_cut() {
        use http_body_util::BodyExt;
        use rowvane_core::durable::ProducerSlotAction;
        use tokio::sync::Semaphore;

        let root = Root::new();
        let data = root.0.join("data");
        let instance = Id::new("35bb9d51-0a1f-4762-a3ea-43c11a2b525c").unwrap();
        let first = Id::new("22222222-2222-4222-8222-222222222222").unwrap();
        let second = Id::new("22222222-2222-4222-8222-222222222223").unwrap();
        let key = ProducerSlotKey {
            slot: 1,
            generation: DecimalU64::new(1),
        };
        let options = StoreOptions {
            group_commit: true,
            ..StoreOptions::default()
        };
        let mut store = EngineStore::initialize(&data, instance, options.clone()).unwrap();
        assert!(matches!(
            store.register_producer(
                first.clone(),
                RegistrationDefinition {
                    label: "first".into()
                }
            ),
            CommitOutcome::Committed(_)
        ));
        assert!(matches!(
            store.apply_producer_slot(ProducerSlotRequest {
                key,
                operation_id: Id::new("22222222-2222-4222-8222-222222222224").unwrap(),
                expected_commit: DecimalU64::new(1),
                action: ProducerSlotAction::Activate {
                    producer_id: second,
                    definition: RegistrationDefinition {
                        label: "second".into()
                    }
                },
            }),
            CommitOutcome::Committed(_)
        ));
        let base_wal = store.published_active_wal_bytes();

        let (release, staged) = channel::channel();
        let (at_next_cut, next_cut) = channel::channel();
        let (finish, finish_wait) = channel::channel();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let capture = observed.clone();
        store.set_observer(move |point, state| {
            if matches!(point, CommitPoint::Synchronized | CommitPoint::Published) {
                capture.lock().unwrap().push((point, state.commit()));
            }
            if point == CommitPoint::Published && state.commit() == 4 {
                at_next_cut.send(()).unwrap();
                finish_wait.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        });
        let task = start(
            move || {
                staged.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(store)
            },
            "run".into(),
            None,
            None,
        )
        .unwrap();
        let submit = |id, route, body: Value| {
            let (reply, response) = oneshot::channel();
            assert!(
                task.commands
                    .try_send(Envelope {
                        writer_enqueued: None,
                        id,
                        route,
                        lifecycle: None,
                        body: Bytes::from(body.to_string()),
                        body_budget: None,
                        reply_budget: None,
                        reply,
                    })
                    .is_ok()
            );
            response
        };
        let request = json!({"key":key,"sequence":"1","expected_commit":"3","mutations":[]});
        let disconnected = submit(
            1,
            Route::Submit,
            json!({"producer_id":first,"sequence":"1","expected_commit":"2","mutations":[]}),
        );
        drop(disconnected);
        let invalid = submit(2, Route::Submit, json!({}));
        let second = submit(3, Route::ProducerSlotSubmit, request.clone());
        release.send(()).unwrap();
        next_cut.recv_timeout(Duration::from_secs(5)).unwrap();
        let events = {
            let published = task.access.published.read().unwrap();
            let (root, events) = published.as_ref().unwrap();
            assert_eq!(root.state.commit(), 3);
            assert_eq!(root.lifecycle, StoreLifecycle::Ready);
            let length = std::fs::metadata(data.join("wal/wal-00000000000000000001.log"))
                .unwrap()
                .len();
            assert!(base_wal < root.active_wal_bytes.get() && root.active_wal_bytes.get() < length);
            events.clone()
        };
        let mut stream = events
            .subscribe(
                "run_id=run&after=0",
                Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            )
            .unwrap();
        let next_event = |bytes: Bytes| serde_json::from_slice::<Value>(&bytes).unwrap();
        let first_event = next_event(
            tokio::time::timeout(Duration::from_secs(2), stream.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap(),
        );
        assert_eq!(first_event["commit_id"], "3");
        assert_eq!(first_event["trace"]["request_id"], "1");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), stream.frame())
                .await
                .is_err()
        );
        finish.send(()).unwrap();
        let (reply, _) = second.await.unwrap();
        let (status, bytes) = reply.into_parts(3);
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["published_commit"], "4");
        assert_eq!(body["commit_id"], "4");
        assert_eq!(body["replayed_receipt"], false);
        let (reply, _) = invalid.await.unwrap();
        assert_eq!(reply.into_parts(2).0, StatusCode::BAD_REQUEST);
        let second_event = next_event(
            tokio::time::timeout(Duration::from_secs(2), stream.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap(),
        );
        assert_eq!(second_event["commit_id"], "4");
        assert_eq!(second_event["trace"]["request_id"], "3");
        assert_eq!(
            first_event["trace"]["synchronized_elapsed_us"],
            second_event["trace"]["synchronized_elapsed_us"]
        );
        assert_eq!(
            *observed.lock().unwrap(),
            [
                (CommitPoint::Synchronized, 2),
                (CommitPoint::Published, 3),
                (CommitPoint::Published, 4)
            ]
        );
        drop(task.commands);
        task.thread.join().unwrap();

        let reopened = EngineStore::open(&data, options).unwrap();
        assert_eq!(reopened.published_commit(), 4);
        assert_eq!(
            reopened
                .producer_status(&first)
                .unwrap()
                .high_water_sequence,
            1
        );
        assert_eq!(
            reopened
                .producer_status_in_slot(key)
                .unwrap()
                .latest_receipt
                .unwrap()
                .commit
                .get(),
            4
        );
    }

    #[test]
    fn group_collection_preserves_the_first_command_past_each_bound() {
        let command = |id, route, len| Envelope {
            writer_enqueued: None,
            id,
            route,
            lifecycle: None,
            body: Bytes::from(vec![0; len]),
            body_budget: None,
            reply_budget: None,
            reply: oneshot::channel().0,
        };
        let (tx, mut rx) = mpsc::channel(32);
        let mut deferred = None;
        let deadline = || Instant::now() + Duration::from_secs(1);
        for id in 1..=16 {
            assert!(tx.try_send(command(id, Route::Submit, 0)).is_ok());
        }
        let group = collect_group(
            command(0, Route::Submit, 0),
            &mut rx,
            &mut deferred,
            deadline(),
        );
        assert_eq!(
            group.iter().map(|cmd| cmd.id).collect::<Vec<_>>(),
            (0..16).collect::<Vec<_>>()
        );
        assert!(deferred.is_none());
        assert_eq!(rx.try_recv().unwrap().id, 16);

        assert!(tx.try_send(command(1, Route::Submit, 1)).is_ok());
        assert!(tx.try_send(command(2, Route::Submit, 1)).is_ok());
        let exact = command(0, Route::Submit, MAX_GROUP_PAYLOAD_BYTES - 1);
        let group = collect_group(exact, &mut rx, &mut deferred, deadline());
        assert_eq!(group.len(), 2);
        assert_eq!(deferred.take().unwrap().id, 2);

        assert!(tx.try_send(command(1, Route::Checkpoint, 0)).is_ok());
        assert!(tx.try_send(command(2, Route::Submit, 0)).is_ok());
        let group = collect_group(
            command(0, Route::Submit, 0),
            &mut rx,
            &mut deferred,
            deadline(),
        );
        assert_eq!(group.len(), 1);
        assert_eq!(deferred.take().unwrap().id, 1);
        let group = collect_group(
            command(0, Route::Submit, 0),
            &mut rx,
            &mut deferred,
            Instant::now(),
        );
        assert_eq!(group.len(), 1);
        assert_eq!(rx.try_recv().unwrap().id, 2);
    }
    #[test]
    fn source_batch_check_respects_shared_read_admission_and_build_readiness() {
        let root = Root::new();
        let instance = Id::new("bdafa72d-020c-4d09-a1de-000000000001").unwrap();
        let run = "bdafa72d-020c-4d09-a1de-000000000002";
        let store = EngineStore::initialize(
            root.0.join("data"),
            instance.clone(),
            StoreOptions::default(),
        )
        .unwrap();
        let events = Arc::new(Events::new(
            store.published_commit(),
            run.into(),
            instance.clone(),
        ));
        let access = EngineAccess::default();
        access.refresh(&store, &events, false, None, || {});
        let check = || {
            let body = json!({"expected":{"instance_id":instance,"run_id":run,"published_commit":"0"},
                "request":{"source_id":"bdafa72d-020c-4d09-a1de-000000000003","epoch":"1",
                    "partition":0,"offset":"1","events":[]}});
            let command = Envelope {
                writer_enqueued: None,
                id: 3,
                route: Route::CheckSourceBatch,
                lifecycle: None,
                body: Bytes::from(body.to_string()),
                body_budget: None,
                reply_budget: None,
                reply: oneshot::channel().0,
            };
            let (reply, _) = access.read(command);
            let (status, bytes) = reply.into_parts(3);
            let problem: Value = serde_json::from_slice(&bytes).unwrap();
            (
                status,
                problem["error"]["code"].as_str().unwrap().to_string(),
            )
        };
        {
            let _preview = access.read_evaluation.lock().unwrap();
            assert_eq!(
                check(),
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "SOURCE_BATCH_CHECK_BUSY".into()
                )
            );
        }
        *access.active.lock().unwrap() = Some(BuildProgress {
            view_id: None,
            table_id: None,
            operation_id: instance.clone(),
            phase: "staging",
            started: Instant::now(),
        });
        assert_eq!(
            check(),
            (StatusCode::SERVICE_UNAVAILABLE, "VIEW_BUILDING".into())
        );
        assert_eq!(store.published_commit(), 0);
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
                    schema_versions: Default::default(),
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
                    schema_versions: Default::default(),
                    expected_commit: None,
                    operations: vec![extra]
                }
            ),
            CommitOutcome::Committed(_)
        ));
        let (status, body) =
            execute(&mut store, &events, 1, Route::Snapshot(view.clone()), &[]).into_parts(1);
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], "SNAPSHOT_LIMIT");
        assert!(body.get("rows").is_none());

        let access = EngineAccess::default();
        access.refresh(&store, &Arc::new(events), false, None, || {});
        let read = |route, body| {
            let (reply, _) = oneshot::channel();
            let command = Envelope {
                writer_enqueued: None,
                id: 2,
                route,
                lifecycle: None,
                body,
                body_budget: None,
                reply_budget: None,
                reply,
            };
            let (response, _) = access.read(command);
            let (status, bytes) = response.into_parts(2);
            assert_eq!(status, StatusCode::OK);
            serde_json::from_slice::<Value>(&bytes).unwrap()
        };
        let mut page = read(
            Route::OpenSnapshot(view),
            Bytes::from_static(br#"{"page_size":"1000"}"#),
        );
        let handle = Id::new(page["handle"].as_str().unwrap()).unwrap();
        let mut expected = 0;
        loop {
            assert_eq!(page["published_commit"], "14");
            assert_eq!(page["offset"], expected.to_string());
            assert_eq!(page["total_rows"], "10001");
            assert_eq!(page["total_multiplicity"], "10001");
            for row in page["rows"].as_array().unwrap() {
                assert_eq!(
                    row["values"],
                    json!([{"type":"int64","value":expected.to_string()}])
                );
                assert_eq!(row["multiplicity"], "1");
                expected += 1;
            }
            let Some(cursor) = page["next_cursor"].as_str() else {
                break;
            };
            page = read(
                Route::SnapshotPage {
                    handle: handle.clone(),
                    cursor: Id::new(cursor).unwrap(),
                },
                Bytes::new(),
            );
        }
        assert_eq!(expected, 10_001);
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
                    rows: SnapshotRows(rows, rows.rows().len()),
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
