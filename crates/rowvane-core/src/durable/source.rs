use super::{
    Change, CommitReceipt, DecimalU64, DurablePreparation, DurableReceipt, DurableState, Id,
    RollingClockPayload, RollingClockStatus, SourceClock, Transition,
    codec::canonical_request_sha256, memory, source_control::SourceControls,
    state::EngineCandidate,
};
use crate::{
    Error, Result, Row, Schema, Value,
    database::{Batch, Database, Mutation, ReportImpactCheck},
    operators::WorkBudget,
    paged_map::PagedMap,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub(super) const VERSION: &str = "3";
pub(crate) const WINDOW_RETENTION_VERSION: &str = "8";
const MAX_PARTITIONS: u32 = 32;
pub const MAX_SOURCE_KEYS: usize = 100_000;
pub const MAX_SOURCES: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceMode {
    ArrivalOrder,
    Versioned,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceRetention {
    #[default]
    KeepRows,
    WindowOnly,
}

impl SourceRetention {
    fn keeps_rows(&self) -> bool {
        *self == Self::KeepRows
    }

    /// Check a view against the source ownership of one known input table.
    pub fn validate_view_input(retention: Option<Self>, plan: &crate::sql::Plan) -> Result<()> {
        if retention.is_none() && (plan.window.is_some() || plan.rolling.is_some()) {
            return Err(Error::new(
                "WINDOW_SOURCE_REQUIRED",
                "a durable window view requires a registered source",
            ));
        }
        if retention == Some(Self::WindowOnly) && plan.window.is_none() {
            return Err(Error::new(
                "WINDOW_ONLY_SOURCE",
                "this source only supports event-time window views",
            ));
        }
        Ok(())
    }

    /// Check whether a newly declared source may own a table with dependent views.
    pub fn validate_new_source(self, has_dependent_views: bool) -> Result<()> {
        if self == Self::WindowOnly && has_dependent_views {
            return Err(Error::new(
                "WINDOW_ONLY_SOURCE",
                "declare window-only retention before attaching dependent views",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDefinition {
    pub table_id: Id,
    pub partitions: u32,
    pub mode: SourceMode,
    #[serde(default, skip_serializing_if = "SourceRetention::keeps_rows")]
    pub retention: SourceRetention,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceEnrollment {
    pub source_id: Id,
    pub definition: SourceDefinition,
    #[serde(default)]
    pub planned_table: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceEnrollmentState {
    WouldRegister,
    AlreadyRegistered,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceChange {
    Upsert { row: Row },
    Delete { key: Value },
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceEvent {
    #[serde(deserialize_with = "super::payload::required_option")]
    pub revision: Option<DecimalU64>,
    pub change: SourceChange,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBatch {
    pub source_id: Id,
    pub epoch: DecimalU64,
    pub partition: u32,
    pub offset: DecimalU64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<DecimalU64>,
    pub events: Vec<SourceEvent>,
}

impl SourceBatch {
    pub fn fingerprint(&self) -> Result<String> {
        canonical_request_sha256(self)
    }
    pub(super) fn schema_version(&self) -> u64 {
        self.schema_version.map_or(1, DecimalU64::get)
    }
    pub(crate) fn payload_version(&self) -> &'static str {
        if self.schema_version.is_some() {
            super::migration::VERSION
        } else {
            VERSION
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceOutcome {
    Applied,
    Duplicate,
    Stale,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceReceipt {
    pub commit: DecimalU64,
    pub offset: DecimalU64,
    pub outcomes: Vec<SourceOutcome>,
    pub changed_key_count: DecimalU64,
}

pub enum SourceBatchCheck {
    WouldApply(SourceReceipt),
    AlreadyCommitted(SourceReceipt),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SourceStatus {
    pub epoch: DecimalU64,
    pub partition: u32,
    pub high_water: DecimalU64,
    pub latest_request_sha256: Option<String>,
    pub latest_receipt: Option<SourceReceipt>,
    pub clock: SourceClock,
    pub partition_ended: bool,
    pub partition_watermark: Option<Value>,
    pub control_sequence: DecimalU64,
    pub latest_control_sha256: Option<String>,
    pub latest_control_receipt: Option<CommitReceipt>,
    #[serde(skip_serializing_if = "SourceRetention::keeps_rows")]
    pub retention: SourceRetention,
    #[serde(skip_serializing_if = "DecimalU64::is_zero")]
    pub retired_keys: DecimalU64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rolling_clock: Option<RollingClockStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<DecimalU64>,
}

#[derive(Serialize)]
pub struct SourceInventoryEntry<'a> {
    pub source_id: &'a Id,
    pub table_id: &'a Id,
    pub epoch: DecimalU64,
    pub schema_version: DecimalU64,
    pub mode: SourceMode,
    pub retention: SourceRetention,
    pub partitions: Vec<SourcePartitionSummary>,
}

#[derive(Serialize)]
pub struct SourceKeyCapacity<'a> {
    pub source_id: &'a Id,
    pub retained_keys: DecimalU64,
    pub key_limit: DecimalU64,
    pub remaining_keys: DecimalU64,
}

#[derive(Serialize)]
pub struct SourcePartitionSummary {
    pub partition: u32,
    pub high_water: DecimalU64,
    pub partition_ended: bool,
    pub control_sequence: DecimalU64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceRegistrationPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub source_id: Id,
    pub epoch: DecimalU64,
    pub definition: SourceDefinition,
    pub receipt: CommitReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBatchPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub request: SourceBatch,
    pub request_sha256: String,
    pub changes: Vec<Change>,
    pub receipt: SourceReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceRevision {
    pub(crate) key: Value,
    pub(crate) revision: DecimalU64,
    pub(crate) sha256: String,
    pub(crate) deleted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) schema_version: Option<DecimalU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) retirement: Option<Box<RetiredRevision>>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetiredRevision {
    pub(crate) commit: DecimalU64,
    pub(crate) partition: u32,
    pub(crate) sequence: DecimalU64,
    pub(crate) instants: Vec<RetiredInstant>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetiredInstant {
    pub(crate) column: usize,
    pub(crate) timestamp: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSnapshot {
    pub registration: SourceRegistrationPayload,
    pub positions: Vec<SourceBatchPayload>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controls: Vec<super::SourceControlPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rolling_clock: Option<RollingClockPayload>,
    pub revisions: Vec<SourceRevision>,
}

#[derive(Serialize)]
pub(crate) struct SourceRevisionRef<'a> {
    pub(crate) source_id: &'a Id,
    pub(crate) revision: &'a SourceRevision,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceRevisionRecord {
    pub(crate) source_id: Id,
    pub(crate) revision: SourceRevision,
}

#[derive(Clone, Copy)]
pub(crate) struct SourceSnapshotRef<'a> {
    pub(crate) registration: &'a SourceRegistrationPayload,
    positions: &'a [Option<Arc<SourceBatchPayload>>],
    controls: &'a SourceControls,
    pub(crate) rolling_clock: Option<&'a RollingClockPayload>,
    revisions: &'a PagedMap<Value, SourceRevision>,
}

impl<'a> SourceSnapshotRef<'a> {
    pub(crate) fn position(self, partition: u32) -> Option<&'a SourceBatchPayload> {
        self.positions.get(partition as usize)?.as_deref()
    }
    pub(crate) fn revision(self, key: &Value) -> Option<SourceRevisionRef<'a>> {
        Some(SourceRevisionRef {
            source_id: &self.registration.source_id,
            revision: self.revisions.get(key)?,
        })
    }
    pub(crate) fn positions(self) -> impl Iterator<Item = &'a SourceBatchPayload> {
        self.positions.iter().flatten().map(Arc::as_ref)
    }
    pub(crate) fn control(self, partition: u32) -> Option<&'a super::SourceControlPayload> {
        self.controls.get(&partition).map(Arc::as_ref)
    }
    pub(crate) fn controls(self) -> impl ExactSizeIterator<Item = &'a super::SourceControlPayload> {
        self.controls.values().map(Arc::as_ref)
    }
    pub(crate) fn revisions(self) -> impl Iterator<Item = SourceRevisionRef<'a>> {
        self.revisions
            .values()
            .map(move |revision| SourceRevisionRef {
                source_id: &self.registration.source_id,
                revision,
            })
    }
    pub(super) fn owned(self) -> SourceSnapshot {
        SourceSnapshot {
            registration: self.registration.clone(),
            positions: self.positions().cloned().collect(),
            controls: self.controls().cloned().collect(),
            rolling_clock: self.rolling_clock.cloned(),
            revisions: self
                .revisions()
                .map(|entry| entry.revision.clone())
                .collect(),
        }
    }
}
#[derive(Clone, Debug)]
pub(super) struct RegisteredSource {
    pub(super) registration: Arc<SourceRegistrationPayload>,
    pub(super) positions: Vec<Option<Arc<SourceBatchPayload>>>,
    pub(super) revisions: PagedMap<Value, SourceRevision>,
    pub(super) controls: Arc<SourceControls>,
    pub(super) rolling_clock: Option<Arc<RollingClockPayload>>,
    pub(super) retired_count: usize,
    pub(super) estimated_bytes: u64,
}

struct StagedEvents {
    revisions: PagedMap<Value, SourceRevision>,
    operations: Vec<Mutation>,
    outcomes: Vec<SourceOutcome>,
}

pub(super) type SourceRegistry = BTreeMap<Id, Arc<RegisteredSource>>;

pub(super) fn registry_bytes(sources: &SourceRegistry) -> u64 {
    sources.values().map(|record| record.estimated_bytes).sum()
}

pub(super) fn batch_payload_bytes(payload: &SourceBatchPayload) -> u64 {
    let request = payload
        .request
        .events
        .iter()
        .map(|event| event.change.estimated_bytes())
        .sum::<u64>();
    let changes = payload
        .changes
        .iter()
        .map(|change| {
            128 + crate::memory::value(&change.key)
                + change
                    .before
                    .iter()
                    .chain(&change.after)
                    .map(crate::memory::row)
                    .sum::<u64>()
        })
        .sum::<u64>();
    320 + request + changes + payload.receipt.outcomes.len() as u64 * 8
}

impl DurableState {
    pub fn source_for_table(&self, table: &Id) -> Option<(&Id, &SourceDefinition)> {
        self.sources.values().find_map(|source| {
            let registration = &source.registration;
            (&registration.definition.table_id == table)
                .then_some((&registration.source_id, &registration.definition))
        })
    }

    pub fn source_inventory(&self) -> Result<Vec<SourceInventoryEntry<'_>>> {
        self.sources
            .values()
            .map(|source| {
                let registration = &source.registration;
                let definition = &registration.definition;
                let partitions = source
                    .positions
                    .iter()
                    .enumerate()
                    .map(|(partition, last)| {
                        let partition = partition as u32;
                        let control = source.controls.get(&partition);
                        SourcePartitionSummary {
                            partition,
                            high_water: last
                                .as_ref()
                                .map_or(DecimalU64::new(0), |last| last.receipt.offset),
                            partition_ended: control.is_some_and(|control| control.ended()),
                            control_sequence: control
                                .map_or(DecimalU64::new(0), |control| control.request.sequence),
                        }
                    })
                    .collect();
                Ok(SourceInventoryEntry {
                    source_id: &registration.source_id,
                    table_id: &definition.table_id,
                    epoch: registration.epoch,
                    schema_version: self.table_schema_version(&definition.table_id)?,
                    mode: definition.mode,
                    retention: definition.retention,
                    partitions,
                })
            })
            .collect()
    }

    pub fn source_key_capacities(&self) -> Result<Vec<SourceKeyCapacity<'_>>> {
        self.sources
            .values()
            .filter(|source| source.registration.definition.mode == SourceMode::Versioned)
            .map(|source| {
                let retained = source.revisions.len();
                let remaining = MAX_SOURCE_KEYS.checked_sub(retained).ok_or_else(|| {
                    Error::new("CORRUPT_STATE", "source revision key limit exceeded")
                })?;
                Ok(SourceKeyCapacity {
                    source_id: &source.registration.source_id,
                    retained_keys: DecimalU64::new(retained as u64),
                    key_limit: DecimalU64::new(MAX_SOURCE_KEYS as u64),
                    remaining_keys: DecimalU64::new(remaining as u64),
                })
            })
            .collect()
    }

    pub fn source_status(&self, id: &Id, partition: u32) -> Result<SourceStatus> {
        let source = self.get_source(id)?;
        let last = source.position(partition)?;
        let control = source.controls.get(&partition);
        Ok(SourceStatus {
            epoch: source.registration.epoch,
            partition,
            high_water: last.map_or(DecimalU64::new(0), |last| last.receipt.offset),
            latest_request_sha256: last.map(|last| last.request_sha256.clone()),
            latest_receipt: last.map(|last| last.receipt.clone()),
            clock: source.clock(),
            partition_ended: control.is_some_and(|control| control.ended()),
            partition_watermark: control.and_then(|control| control.partition_watermark.clone()),
            control_sequence: control
                .map_or(DecimalU64::new(0), |control| control.request.sequence),
            latest_control_sha256: control.map(|control| control.request_sha256.clone()),
            latest_control_receipt: control.map(|control| control.receipt.clone()),
            retention: source.registration.definition.retention,
            retired_keys: DecimalU64::new(source.retired_count as u64),
            rolling_clock: source
                .rolling_clock
                .as_deref()
                .map(RollingClockPayload::status),
            schema_version: Some(
                self.table_schema_version(&source.registration.definition.table_id)?,
            )
            .filter(|version| version.get() > 1),
        })
    }

    pub(super) fn get_source(&self, id: &Id) -> Result<&RegisteredSource> {
        self.sources
            .get(id)
            .map(Arc::as_ref)
            .ok_or_else(|| Error::new("UNKNOWN_SOURCE", "source is not registered"))
    }

    pub(super) fn owns_source_table(&self, table: &str) -> bool {
        self.source_retention(table).is_some()
    }

    pub(super) fn source_retention(&self, table: &str) -> Option<SourceRetention> {
        self.sources
            .values()
            .map(|source| &source.registration.definition)
            .find(|definition| definition.table_id.as_str() == table)
            .map(|definition| definition.retention)
    }

    fn source_schema(&self, table: &Id) -> Result<Schema> {
        self.database.table_schema(table.as_str()).cloned()
    }

    /// Check proposed source definitions against this immutable state.
    pub fn check_source_enrollment(
        &self,
        entries: &[SourceEnrollment],
    ) -> Result<Vec<SourceEnrollmentState>> {
        if entries.is_empty() || entries.len() > MAX_SOURCES {
            return Err(Error::new(
                "SOURCE_ENROLLMENT_INPUT",
                "choose a bounded group of source registrations",
            ));
        }
        let mut source_ids = BTreeSet::new();
        let mut tables = BTreeSet::new();
        let mut states = Vec::with_capacity(entries.len());
        let mut new_sources = 0;
        for entry in entries {
            if !source_ids.insert(&entry.source_id) || !tables.insert(&entry.definition.table_id) {
                return Err(Error::new(
                    "SOURCE_ENROLLMENT_INPUT",
                    "source and table IDs must be unique in the check",
                ));
            }
            if self
                .source_enrollment(&entry.source_id, &entry.definition, entry.planned_table)?
                .is_some()
            {
                states.push(SourceEnrollmentState::AlreadyRegistered);
            } else {
                states.push(SourceEnrollmentState::WouldRegister);
                new_sources += 1;
            }
        }
        if self.sources.len() + new_sources > MAX_SOURCES {
            return Err(Error::new("SOURCE_LIMIT", "source capacity is full"));
        }
        Ok(states)
    }

    fn source_enrollment(
        &self,
        source_id: &Id,
        definition: &SourceDefinition,
        planned_table: bool,
    ) -> Result<Option<&SourceRegistrationPayload>> {
        if self.database.uses_cold_rows() {
            return Err(Error::new(
                "UNSUPPORTED_STORAGE_FORMAT",
                "source ingestion requires in-memory base state",
            ));
        }
        definition.validate()?;
        if let Some(source) = self.sources.get(source_id) {
            if &source.registration.definition == definition && !planned_table {
                return Ok(Some(&source.registration));
            }
            return Err(Error::new(
                "SOURCE_REGISTRATION_CONFLICT",
                "source has a different registration",
            ));
        }
        if self.sources.len() >= MAX_SOURCES {
            return Err(Error::new("SOURCE_LIMIT", "source capacity is full"));
        }
        let table = definition.table_id.as_str();
        if self.owns_source_table(table) {
            return Err(source_ownership());
        }
        match self.database.table_row_count(table) {
            Err(error) if planned_table && error.code == "UNKNOWN_TABLE" => {}
            Err(error) => return Err(error),
            Ok(_) if planned_table => {
                return Err(Error::new(
                    "SOURCE_ENROLLMENT_INPUT",
                    "the planned table already exists",
                ));
            }
            Ok(0) => {
                definition
                    .retention
                    .validate_new_source(self.database.has_view_on(table))?;
                self.database.table_schema(table)?;
            }
            Ok(_) => return Err(source_ownership()),
        }
        Ok(None)
    }

    pub(crate) fn prepare_source_registration(
        &self,
        source_id: Id,
        definition: SourceDefinition,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        if let Some(existing) = self.source_enrollment(&source_id, &definition, false)? {
            return Ok(DurablePreparation::Existing(
                DurableReceipt::SourceRegistration(existing.receipt.clone()),
            ));
        }
        let commit = self
            .commit()
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let version = definition.version();
        let registration = Arc::new(SourceRegistrationPayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            source_id: source_id.clone(),
            epoch: DecimalU64::new(1),
            definition,
            receipt: CommitReceipt {
                commit: DecimalU64::new(commit),
            },
        });
        let mut budget = self.budget(recovery)?;
        let transition = Arc::new(Transition::SourceRegistration(Box::new(
            registration.as_ref().clone(),
        )));
        budget.reserve_bytes(
            memory::transition(&transition) + 640 + self.sources.len() as u64 * 128,
        )?;
        let candidate = self.database.prepare_policy(
            &Batch::default(),
            &self.core_limits(&budget, recovery),
            recovery,
        )?;
        budget.reserve_bytes(candidate.receipt().staged_bytes_estimate)?;
        budget.charge(candidate.receipt().work_units)?;
        let mut sources = self.sources.as_ref().clone();
        sources.insert(source_id, Arc::new(RegisteredSource::new(registration)));
        self.finish_with_metadata(
            EngineCandidate::Data(candidate),
            transition,
            self.catalog.clone(),
            self.producers.clone(),
            (self.slots.clone(), Arc::new(sources)),
            budget,
        )
    }

    pub(crate) fn prepare_source_batch(
        &self,
        request: SourceBatch,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        let limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        self.prepare_source_batch_with_limits(request, recovery, limits, None)
    }

    pub(crate) fn prepare_source_check(
        &self,
        request: SourceBatch,
        max_staged_bytes: u64,
        report: Option<ReportImpactCheck<'_>>,
    ) -> Result<DurablePreparation> {
        let mut limits = self.limits.clone();
        const MAX_EVENTS: usize = 1_000;
        if request.events.len() > MAX_EVENTS {
            return Err(Error::new(
                "SOURCE_BATCH_CHECK_LIMIT",
                "source batch check exceeds the event limit",
            ));
        }
        limits.max_work = limits.max_work.min(250_000);
        limits.max_staged_bytes = limits.max_staged_bytes.min(max_staged_bytes);
        self.prepare_source_batch_with_limits(request, false, limits, report)
    }

    fn prepare_source_batch_with_limits(
        &self,
        request: SourceBatch,
        recovery: bool,
        limits: crate::limits::Limits,
        report: Option<ReportImpactCheck<'_>>,
    ) -> Result<DurablePreparation> {
        let source = self.get_source(&request.source_id)?;
        if request.epoch != source.registration.epoch {
            return Err(Error::new(
                "SOURCE_EPOCH_STALE",
                "source request uses a different epoch",
            ));
        }
        if request.offset.get() == 0 {
            return Err(Error::new("SOURCE_OFFSET", "source offset starts at one"));
        }
        let latest = source.position(request.partition)?;
        let high_water = latest.map_or(0, |latest| latest.receipt.offset.get());
        if request.offset.get() == high_water {
            let latest = latest.expect("nonzero offset has a receipt");
            return if latest.request == request {
                Ok(DurablePreparation::Existing(DurableReceipt::Source(
                    latest.receipt.clone(),
                )))
            } else {
                Err(Error::new(
                    "SOURCE_OFFSET_CONFLICT",
                    "source offset already has a different request",
                ))
            };
        }
        if request.offset.get() < high_water {
            return Err(Error::new(
                "SOURCE_OFFSET_EXPIRED",
                "only the latest partition receipt is retained",
            ));
        }
        if high_water.checked_add(1) != Some(request.offset.get()) {
            return Err(Error::new(
                "SOURCE_OFFSET_GAP",
                "partition offset must advance by exactly one",
            ));
        }
        if source
            .controls
            .get(&request.partition)
            .is_some_and(|control| control.ended())
        {
            return Err(Error::new(
                "SOURCE_PARTITION_ENDED",
                "source partition has ended",
            ));
        }
        let table = &source.registration.definition.table_id;
        let schema_version = self.table_schema_version(table)?.get();
        if request.schema_version() != schema_version {
            return Err(Error::new(
                "SCHEMA_VERSION_STALE",
                "table schema version changed",
            ));
        }
        if request.events.is_empty() || request.events.len() > limits.max_batch_ops {
            return Err(Error::new(
                "SOURCE_BATCH_LIMIT",
                "source batch exceeds its event bound",
            ));
        }
        let mut budget = self.budget_with_limits(&limits)?;
        let stats = crate::canonical::metrics::serialized(
            &request,
            crate::journal::MAX_FRAME_BYTES - 96,
            limits.max_staged_bytes,
        )?;
        budget.reserve_bytes(
            stats
                .working_bytes()
                .saturating_add(
                    request
                        .events
                        .iter()
                        .map(|event| event.change.estimated_bytes())
                        .sum::<u64>()
                        .saturating_mul(2),
                )
                .saturating_add(self.sources.len() as u64 * 128),
        )?;
        let schema = self.source_schema(table)?;
        let additions =
            if schema_version > 1 && source.registration.definition.mode == SourceMode::Versioned {
                budget.charge(self.catalog.len() as u64)?;
                budget.reserve_bytes(schema_version.saturating_mul(
                    2 * std::mem::size_of::<&super::SchemaMigrationPayload>() as u64,
                ))?;
                super::migration::schema_additions(&self.catalog, table, self.commit())
            } else {
                Vec::new()
            };
        let digest = request.fingerprint()?;
        let StagedEvents {
            revisions,
            operations,
            outcomes,
        } = source.stage_events(&request, &schema, &self.database, &additions, &mut budget)?;
        let batch = Batch {
            expected_commit: None,
            operations,
        };
        let remaining = Self::remaining_limits(&budget, limits);
        let candidate = match report {
            Some(report) => self
                .database
                .prepare_report_impact(&batch, &remaining, report),
            None => self.database.prepare_policy(&batch, &remaining, recovery),
        }?;
        budget.reserve_bytes(candidate.receipt().staged_bytes_estimate)?;
        budget.charge(candidate.receipt().work_units)?;
        budget.reserve_bytes(memory::changes(candidate.changes()))?;
        let mut changes = Vec::with_capacity(candidate.changes().len());
        for change in candidate.changes() {
            changes.push(Change {
                table_id: Id::new(&change.table_id)?,
                key: change.key.clone(),
                before: change.before.clone(),
                after: change.after.clone(),
            });
        }
        let id = request.source_id.clone();
        let position = request.partition as usize;
        let version = request.payload_version();
        let payload = SourceBatchPayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            receipt: SourceReceipt {
                commit: DecimalU64::new(candidate.receipt().commit),
                offset: request.offset,
                outcomes,
                changed_key_count: DecimalU64::new(changes.len() as u64),
            },
            request,
            request_sha256: digest,
            changes,
        };
        let payload_bytes = batch_payload_bytes(&payload);
        budget.reserve_bytes(payload_bytes)?;
        let transition = Arc::new(Transition::SourceBatch(Box::new(payload.clone())));
        let mut positions = source.positions.clone();
        positions[position] = Some(Arc::new(payload));
        let estimated_bytes = source.estimated_bytes
            - latest.map_or(0, batch_payload_bytes)
            - source.revisions.entries_bytes()
            + payload_bytes
            + revisions.entries_bytes();
        let mut sources = self.sources.as_ref().clone();
        sources.insert(
            id,
            Arc::new(RegisteredSource {
                registration: source.registration.clone(),
                positions,
                revisions,
                controls: source.controls.clone(),
                rolling_clock: source.rolling_clock.clone(),
                retired_count: source.retired_count,
                estimated_bytes,
            }),
        );
        self.finish_with_metadata(
            EngineCandidate::Data(candidate),
            transition,
            self.catalog.clone(),
            self.producers.clone(),
            (self.slots.clone(), Arc::new(sources)),
            budget,
        )
    }
}

fn source_ownership() -> Error {
    Error::new(
        "SOURCE_OWNERSHIP_CONFLICT",
        "source needs an unclaimed empty table",
    )
}

impl SourceDefinition {
    pub(super) fn version(&self) -> &'static str {
        if self.retention == SourceRetention::WindowOnly {
            WINDOW_RETENTION_VERSION
        } else {
            VERSION
        }
    }

    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_PARTITIONS).contains(&self.partitions) {
            return Err(Error::new(
                "SOURCE_PARTITION_LIMIT",
                "source partitions must be between 1 and 32",
            ));
        }
        if self.retention == SourceRetention::WindowOnly && self.mode != SourceMode::Versioned {
            return Err(Error::new(
                "SOURCE_RETENTION_MODE",
                "window-only retention requires versioned ingestion",
            ));
        }
        Ok(())
    }
}

impl RegisteredSource {
    pub(super) fn new(registration: Arc<SourceRegistrationPayload>) -> Self {
        Self {
            positions: vec![None; registration.definition.partitions as usize],
            registration,
            revisions: PagedMap::default(),
            controls: Arc::default(),
            rolling_clock: None,
            retired_count: 0,
            estimated_bytes: 640,
        }
    }

    pub(super) fn position(&self, partition: u32) -> Result<Option<&SourceBatchPayload>> {
        self.positions
            .get(partition as usize)
            .map(Option::as_deref)
            .ok_or_else(|| Error::new("SOURCE_PARTITION", "unknown source partition"))
    }

    pub(super) fn snapshot(&self) -> SourceSnapshotRef<'_> {
        SourceSnapshotRef {
            registration: &self.registration,
            positions: &self.positions,
            controls: &self.controls,
            rolling_clock: self.rolling_clock.as_deref(),
            revisions: &self.revisions,
        }
    }

    fn stage_events(
        &self,
        request: &SourceBatch,
        schema: &Schema,
        database: &Database,
        additions: &[&super::SchemaMigrationPayload],
        budget: &mut WorkBudget,
    ) -> Result<StagedEvents> {
        budget.charge(request.events.len() as u64)?;
        let mut revisions = self.revisions.clone();
        let mut unreserved_edits = request.events.len();
        let mut mutations = BTreeMap::new();
        let mut outcomes = Vec::with_capacity(request.events.len());
        let table = &self.registration.definition.table_id;
        let window_rows = database
            .has_window_on(table.as_str())
            .then(|| database.table_rows(table.as_str()))
            .transpose()?;
        for event in &request.events {
            let key = event.change.key(schema)?;
            let outcome = match (self.registration.definition.mode, event.revision) {
                (SourceMode::ArrivalOrder, None) => SourceOutcome::Applied,
                (SourceMode::Versioned, Some(revision)) => {
                    let changed = RevisionEvent {
                        revision,
                        schema_version: request.schema_version(),
                        change: &event.change,
                    };
                    apply_revision(
                        &mut revisions,
                        &mut unreserved_edits,
                        key,
                        changed,
                        additions,
                        budget,
                    )?
                }
                _ => {
                    return Err(Error::new(
                        "SOURCE_REVISION_MODE",
                        "source event revision does not match the registered mode",
                    ));
                }
            };
            if outcome == SourceOutcome::Applied {
                if let Some(rows) = window_rows {
                    // Check each effective correction before overwriting its staged image.
                    let before = match mutations.get(key) {
                        Some(Mutation::Upsert { row, .. }) => Some(row),
                        Some(_) => None,
                        None => rows.get(key),
                    };
                    let after = event.change.row();
                    database.validate_window_change(table.as_str(), before, after, budget)?;
                }
                mutations.insert(key.clone(), event.change.mutation(table));
            }
            outcomes.push(outcome);
        }
        Ok(StagedEvents {
            revisions,
            operations: mutations.into_values().collect(),
            outcomes,
        })
    }
}

impl SourceChange {
    pub(super) fn row(&self) -> Option<&Row> {
        match self {
            Self::Upsert { row } => Some(row),
            Self::Delete { .. } => None,
        }
    }
    fn estimated_bytes(&self) -> u64 {
        128 + match self {
            Self::Upsert { row } => crate::memory::row(row),
            Self::Delete { key } => crate::memory::value(key),
        }
    }
    pub(crate) fn key<'a>(&'a self, schema: &Schema) -> Result<&'a Value> {
        match self {
            Self::Upsert { row } => {
                schema.validate(row)?;
                Ok(&row[schema.primary_key()])
            }
            Self::Delete { key } => {
                key.validate()?;
                if key.is_null()
                    || key.data_type() != schema.columns()[schema.primary_key()].data_type
                {
                    return Err(Error::new(
                        "SOURCE_KEY_TYPE",
                        "source delete key differs from the registered table key",
                    ));
                }
                Ok(key)
            }
        }
    }

    pub fn mutation(&self, table: &Id) -> Mutation {
        match self {
            Self::Upsert { row } => Mutation::Upsert {
                table_id: table.as_str().into(),
                row: row.clone(),
            },
            Self::Delete { key } => Mutation::Delete {
                table_id: table.as_str().into(),
                key: key.clone(),
            },
        }
    }
}

pub(super) fn revision_bytes(record: &SourceRevision) -> u64 {
    revision_entry_bytes(&record.key) + revision_retirement_bytes(record)
}

pub(super) fn revision_allocation_bytes(record: &SourceRevision) -> u64 {
    revision_entry_allocation_bytes(&record.key) + revision_retirement_bytes(record)
}

fn revision_retirement_bytes(record: &SourceRevision) -> u64 {
    record.retirement.as_ref().map_or(0, |retirement| {
        retirement_bytes(retirement.instants.capacity())
    })
}

// Keep the logical retained charge independent of the in-memory index so
// existing checkpoints can reopen with the same configured state limit.
fn revision_entry_bytes(key: &Value) -> u64 {
    let text = match key {
        Value::Text(Some(key)) => key.len() as u64,
        _ => 0,
    };
    192 + text.saturating_mul(2)
}

fn revision_entry_allocation_bytes(key: &Value) -> u64 {
    // The marker and its lookup key each have an Arc header. Charge the
    // digest and a share of leaf storage as well as both key images.
    (std::mem::size_of::<SourceRevision>() - std::mem::size_of::<Value>()
        + 4 * std::mem::size_of::<usize>()
        + 128) as u64
        + 2 * crate::memory::value(key)
}

pub(super) fn retirement_bytes(instants: usize) -> u64 {
    (std::mem::size_of::<RetiredRevision>() + instants * std::mem::size_of::<RetiredInstant>())
        as u64
}

struct RevisionEvent<'a> {
    revision: DecimalU64,
    schema_version: u64,
    change: &'a SourceChange,
}

impl SourceRevision {
    pub(super) fn schema_version(&self) -> u64 {
        self.schema_version.map_or(1, DecimalU64::get)
    }
}

pub(super) fn revision_fingerprint(
    change: &SourceChange,
    event_version: u64,
    revision_version: u64,
    additions: &[&super::SchemaMigrationPayload],
    budget: &mut WorkBudget,
) -> Result<Option<String>> {
    if revision_version == event_version || matches!(change, SourceChange::Delete { .. }) {
        return super::codec::canonical_request_sha256(change).map(Some);
    }
    let SourceChange::Upsert { row } = change else {
        unreachable!("delete is independent of schema width")
    };
    let Some(original) = row_at_schema(row, event_version, revision_version, additions, budget)?
    else {
        return Ok(None);
    };
    budget.reserve_bytes(crate::memory::row(row))?;
    super::codec::canonical_request_sha256(&SourceChange::Upsert {
        row: original.to_vec(),
    })
    .map(Some)
}

pub(super) fn row_at_schema<'a>(
    row: &'a Row,
    event_version: u64,
    revision_version: u64,
    additions: &[&super::SchemaMigrationPayload],
    budget: &mut WorkBudget,
) -> Result<Option<&'a [Value]>> {
    let Some(count) = event_version
        .checked_sub(revision_version)
        .and_then(|count| usize::try_from(count).ok())
    else {
        return Ok(None);
    };
    let Some(split) = row.len().checked_sub(count) else {
        return Ok(None);
    };
    let (original, added) = row.split_at(split);
    let mut migrations = additions.iter().filter(|payload| {
        let version = payload.receipt.schema_version.get();
        version > revision_version && version <= event_version
    });
    for value in added {
        budget.charge(1)?;
        let Some(migration) = migrations.next() else {
            return Ok(None);
        };
        let matches = migration.request.default.as_ref().map_or_else(
            || value.is_null() && value.data_type() == migration.request.column.data_type,
            |default| default == value,
        );
        if !matches {
            return Ok(None);
        }
    }
    Ok(Some(original))
}

fn apply_revision(
    revisions: &mut PagedMap<Value, SourceRevision>,
    unreserved_edits: &mut usize,
    key: &Value,
    event: RevisionEvent<'_>,
    additions: &[&super::SchemaMigrationPayload],
    budget: &mut WorkBudget,
) -> Result<SourceOutcome> {
    let previous = revisions.get(key);
    if let Some(previous) = previous {
        if event.revision < previous.revision {
            return Ok(SourceOutcome::Stale);
        }
        if event.revision == previous.revision {
            let digest = revision_fingerprint(
                event.change,
                event.schema_version,
                previous.schema_version(),
                additions,
                budget,
            )?;
            return if digest.as_deref() == Some(&previous.sha256) {
                Ok(SourceOutcome::Duplicate)
            } else {
                Err(Error::new(
                    "SOURCE_REVISION_CONFLICT",
                    "source key already has different content at this revision",
                ))
            };
        }
        if previous.retirement.is_some() {
            return Err(Error::new(
                "SOURCE_RETIRED_KEY",
                "a new revision of a retired row requires a new dataset",
            ));
        }
    } else if revisions.len() == MAX_SOURCE_KEYS {
        return Err(Error::new(
            "SOURCE_KEY_LIMIT",
            "source revision and tombstone capacity is full",
        ));
    }
    if *unreserved_edits != 0 {
        // Each event can edit at most one marker. An all-stale or duplicate
        // batch shares all revision pages without allocating edit workspace.
        let growth = (*unreserved_edits - usize::from(previous.is_some()))
            .min(MAX_SOURCE_KEYS - revisions.len());
        revisions.reserve_edits(*unreserved_edits, growth, budget)?;
        *unreserved_edits = 0;
    }
    let entry_bytes = revision_entry_bytes(key);
    budget.reserve_bytes(revision_entry_allocation_bytes(key))?;
    let record = SourceRevision {
        key: key.clone(),
        revision: event.revision,
        schema_version: (event.schema_version > 1).then_some(DecimalU64::new(event.schema_version)),
        sha256: super::codec::canonical_request_sha256(event.change)?,
        deleted: matches!(event.change, SourceChange::Delete { .. }),
        retirement: None,
    };
    revisions.insert_reserved(key.clone(), record, entry_bytes, budget)?;
    Ok(SourceOutcome::Applied)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DataType, Identifier,
        durable::{StoredColumn, TableDefinition},
        limits::Limits,
    };

    #[test]
    fn one_key_correction_fits_without_copying_retained_tombstones() {
        let mut state = DurableState::new(Limits::default());
        let table = Id::new("58300000-0000-4000-8000-000000000001").unwrap();
        let view = Id::new("58300000-0000-4000-8000-000000000002").unwrap();
        let source = Id::new("58300000-0000-4000-8000-000000000003").unwrap();
        let column = Id::new("58300000-0000-4000-8000-000000000004").unwrap();
        let pending = |prepared| match prepared {
            DurablePreparation::Pending(candidate) => *candidate,
            other => panic!("expected a staged commit, got {other:?}"),
        };
        let commit = |prepared: Result<_>, state: &mut DurableState| {
            state.publish(pending(prepared.unwrap())).unwrap();
        };
        let facts = TableDefinition {
            name: Identifier::new("facts", false).unwrap(),
            primary_key_column_id: column.clone(),
            columns: vec![StoredColumn {
                column_id: column,
                name: Identifier::new("id", false).unwrap(),
                data_type: DataType::Int64,
                nullable: false,
            }],
        };
        commit(state.prepare_table(table.clone(), facts), &mut state);
        commit(
            state.prepare_view(
                view.clone(),
                Identifier::new("totals", false).unwrap(),
                "SELECT COUNT(*) AS n FROM facts".into(),
            ),
            &mut state,
        );
        let definition = SourceDefinition {
            table_id: table,
            partitions: 1,
            mode: SourceMode::Versioned,
            retention: SourceRetention::KeepRows,
        };
        commit(
            state.prepare_source_registration(source.clone(), definition, false),
            &mut state,
        );

        let batch = |offset, events| SourceBatch {
            source_id: source.clone(),
            epoch: DecimalU64::new(1),
            partition: 0,
            offset: DecimalU64::new(offset),
            schema_version: None,
            events,
        };
        let change = |revision, operation| SourceEvent {
            revision: Some(DecimalU64::new(revision)),
            change: operation,
        };
        let key = Value::Int64(Some(0));
        let insert = batch(
            1,
            vec![change(
                1,
                SourceChange::Upsert {
                    row: vec![key.clone()],
                },
            )],
        );
        commit(state.prepare_source_batch(insert, false), &mut state);
        let deletion = |revision, key| change(revision, SourceChange::Delete { key });
        for offset in 0..4 {
            let start = 1 + offset * 1_000;
            let deletions = (start..start + 1_000)
                .map(|id| deletion(1, Value::Int64(Some(id))))
                .collect();
            commit(
                state.prepare_source_batch(batch((offset + 2) as u64, deletions), false),
                &mut state,
            );
        }
        let pinned = state.clone();
        assert_eq!(pinned.get_source(&source).unwrap().revisions.len(), 4_001);
        // Check admission separately from reconstruction of the entire store.
        let correction = batch(6, vec![deletion(2, key.clone())]);
        state.limits.max_staged_bytes = 8 * 1024;
        assert!(
            matches!(state.prepare_source_batch(correction.clone(), false),
            Err(error) if error.code == "MEMORY_LIMIT")
        );
        assert_eq!(state.commit(), pinned.commit());
        state.limits.max_staged_bytes = 160 * 1024;
        let candidate = pending(
            state
                .prepare_source_batch(correction.clone(), false)
                .unwrap(),
        );
        assert!(candidate.work_units() <= 2_000);
        let receipt = state.publish(candidate).unwrap();
        assert!(
            matches!(state.prepare_source_batch(correction, false).unwrap(),
            DurablePreparation::Existing(exact) if exact == receipt)
        );
        for (state, offset, revision, count) in [(&pinned, 5, 1, 1), (&state, 6, 2, 0)] {
            assert_eq!(
                state.source_status(&source, 0).unwrap().high_water.get(),
                offset
            );
            let marker = state
                .get_source(&source)
                .unwrap()
                .revisions
                .get(&key)
                .unwrap();
            assert_eq!(marker.revision.get(), revision);
            let result = state.database().snapshot_ref(view.as_str()).unwrap().result;
            assert_eq!(
                result.rows().keys().next().unwrap(),
                &[Value::Int128(Some(count))]
            );
        }
    }
}
