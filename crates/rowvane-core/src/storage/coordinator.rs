use super::*;
use crate::{
    Error, Identifier, Result,
    database::{ReportImpact, ReportImpactCheck, ReportImpactRows, ReportImpactTarget, Snapshot},
    durable::*,
    journal::{Frame, JournalWriter, MAX_FRAME_BYTES, MAX_GROUP_FRAMES, WriterStatus},
    limits::Limits,
};
use std::{
    path::Path,
    sync::{Arc, Weak},
    time::Instant,
};

#[derive(Clone, Debug)]
pub struct StoreOptions {
    pub limits: Limits,
    pub max_payload_bytes: usize,
    pub max_wal_bytes: u64,
    pub minimum_free_bytes: u64,
    pub checkpoint_wal_bytes: u64,
    pub checkpoint_commits: u64,
    pub group_commit: bool,
    pub disk_state: bool,
    pub workspace_key: Option<Arc<crate::privacy::WorkspaceKey>>,
}

pub struct TransactionCheck {
    pub already_committed: bool,
    pub request_sha256: String,
    pub receipt: StableReceipt,
    pub report_impact: Option<ReportImpact>,
    pub report_rows: Option<ReportImpactRows>,
}

pub enum RollingClockCheck {
    WouldCommit(ReportImpact),
    AlreadyCommitted(CommitReceipt),
}

pub enum SourceControlCheck {
    WouldCommit(SourceControlProjection),
    AlreadyCommitted(CommitReceipt),
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            max_payload_bytes: 8 * 1_048_576,
            max_wal_bytes: 256 * 1_048_576,
            minimum_free_bytes: 128 * 1_048_576,
            checkpoint_wal_bytes: 64 * 1_048_576,
            checkpoint_commits: 10_000,
            group_commit: false,
            disk_state: false,
            workspace_key: None,
        }
    }
}
impl StoreOptions {
    pub fn check_source_control(
        &self,
        state: &DurableState,
        request: SourceControl,
    ) -> Result<SourceControlCheck> {
        if self.disk_state || state.database().uses_cold_rows() {
            return Err(Error::new(
                "SOURCE_CONTROL_CHECK_UNSUPPORTED",
                "source control checks require memory-backed base rows",
            ));
        }
        let staged_limit = self.limits.max_staged_bytes.min(32 * 1_048_576);
        match state.prepare_source_control_check(request, staged_limit)? {
            DurablePreparation::Pending(candidate) => {
                let payload = self.frame_payload(&candidate, staged_limit)?;
                if self.workspace_key.is_some() {
                    Self::check_encrypted_staging(&candidate, payload.capacity(), staged_limit)?;
                }
                if let Some(projection) = candidate.source_control_projection() {
                    return Ok(SourceControlCheck::WouldCommit(projection));
                }
            }
            DurablePreparation::Existing(DurableReceipt::SourceControl(receipt)) => {
                return Ok(SourceControlCheck::AlreadyCommitted(receipt));
            }
            _ => {}
        }
        Err(Error::new(
            "INVARIANT_VIOLATION",
            "the source control projection is unavailable",
        ))
    }

    pub fn check_rolling_clock(
        &self,
        state: &DurableState,
        request: RollingClock,
        report: ReportImpactTarget<'_>,
    ) -> Result<RollingClockCheck> {
        if self.disk_state || state.database().uses_cold_rows() {
            return Err(Error::new(
                "ROLLING_CLOCK_CHECK_UNSUPPORTED",
                "rolling clock checks require memory-backed base rows",
            ));
        }
        let mut summary = ReportImpact::default();
        let report = ReportImpactCheck {
            target: report,
            summary: &mut summary,
            rows: None,
        };
        match state.prepare_rolling_clock_with_report(request, false, Some(report))? {
            DurablePreparation::Pending(candidate) => {
                let staged_limit = self.limits.max_staged_bytes.min(32 * 1_048_576);
                let payload = self.frame_payload(&candidate, staged_limit)?;
                if self.workspace_key.is_some() {
                    Self::check_encrypted_staging(&candidate, payload.capacity(), staged_limit)?;
                }
                Ok(RollingClockCheck::WouldCommit(summary))
            }
            DurablePreparation::Existing(DurableReceipt::RollingClock(receipt)) => {
                Ok(RollingClockCheck::AlreadyCommitted(receipt))
            }
            _ => Err(Error::new(
                "INVARIANT_VIOLATION",
                "rolling clock receipt is unavailable",
            )),
        }
    }

    pub fn check_transaction(
        &self,
        state: &DurableState,
        producer: &Id,
        sequence: u64,
        request: Request,
    ) -> Result<TransactionCheck> {
        self.check_transaction_origin(state, producer, None, sequence, request, None)
    }

    pub fn check_transaction_in_slot(
        &self,
        state: &DurableState,
        key: ProducerSlotKey,
        sequence: u64,
        request: Request,
    ) -> Result<TransactionCheck> {
        let producer = state.slot_producer(key)?;
        self.check_transaction_origin(state, producer, Some(key), sequence, request, None)
    }

    pub fn check_transaction_for(
        &self,
        state: &DurableState,
        origin: &GroupOrigin,
        sequence: u64,
        request: Request,
        report: Option<ReportImpactTarget<'_>>,
    ) -> Result<TransactionCheck> {
        self.check_transaction_for_with_rows(
            state,
            origin,
            sequence,
            request,
            report.map(|target| (target, false)),
        )
    }

    pub fn check_transaction_for_with_rows(
        &self,
        state: &DurableState,
        origin: &GroupOrigin,
        sequence: u64,
        request: Request,
        report: Option<(ReportImpactTarget<'_>, bool)>,
    ) -> Result<TransactionCheck> {
        let (producer, slot) = match origin {
            GroupOrigin::Producer(producer) => (producer, None),
            GroupOrigin::Slot(key) => (state.slot_producer(*key)?, Some(*key)),
        };
        self.check_transaction_origin(state, producer, slot, sequence, request, report)
    }

    fn check_transaction_origin(
        &self,
        state: &DurableState,
        producer: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
        report: Option<(ReportImpactTarget<'_>, bool)>,
    ) -> Result<TransactionCheck> {
        if self.disk_state || state.database().uses_cold_rows() {
            return Err(Error::new(
                "TRANSACTION_CHECK_UNSUPPORTED",
                "transaction checks require memory-backed base rows",
            ));
        }
        if state
            .producer_label(producer)
            .is_some_and(|label| delivery_producer_label_matches(producer, label))
        {
            return Err(Error::new(
                "GATEWAY_PRODUCER_RESERVED",
                "the delivery gateway owns this producer",
            ));
        }
        let staged_limit = self.limits.max_staged_bytes.min(32 * 1_048_576);
        let invariant = || {
            Error::new(
                "INVARIANT_VIOLATION",
                "direct transaction check receipt is unavailable",
            )
        };
        let mut report_summary = ReportImpact::default();
        let mut report_rows = ReportImpactRows::default();
        let report_check = report.map(|(target, include_rows)| ReportImpactCheck {
            target,
            summary: &mut report_summary,
            rows: include_rows.then_some(&mut report_rows),
        });
        match state.prepare_submit_check(
            producer,
            slot,
            sequence,
            request,
            staged_limit,
            report_check,
        )? {
            DurablePreparation::Pending(candidate) => {
                let payload = self.frame_payload(&candidate, staged_limit)?;
                if self.workspace_key.is_some() {
                    Self::check_encrypted_staging(&candidate, payload.capacity(), staged_limit)?;
                }
                let Transition::DataBatch(batch) = candidate.transition() else {
                    return Err(invariant());
                };
                Ok(TransactionCheck {
                    already_committed: false,
                    request_sha256: batch.request_sha256.clone(),
                    receipt: batch.receipt.clone(),
                    report_impact: report.map(|_| report_summary),
                    report_rows: report
                        .and_then(|(_, include_rows)| include_rows.then_some(report_rows)),
                })
            }
            DurablePreparation::Existing(DurableReceipt::Data(receipt)) => {
                let position = match slot {
                    Some(key) => state.producer_status_in_slot(key)?,
                    None => state.producer_status(producer)?,
                };
                let request_sha256 = position.latest_request_sha256.ok_or_else(invariant)?;
                Ok(TransactionCheck {
                    already_committed: true,
                    request_sha256,
                    receipt,
                    report_impact: None,
                    report_rows: None,
                })
            }
            _ => Err(invariant()),
        }
    }

    pub fn check_source_batch(
        &self,
        state: &DurableState,
        request: SourceBatch,
    ) -> Result<SourceBatchCheck> {
        self.check_source_batch_with_report(state, request, None)
            .map(|(checked, _)| checked)
    }

    pub fn check_source_batch_with_report(
        &self,
        state: &DurableState,
        request: SourceBatch,
        report: Option<ReportImpactTarget<'_>>,
    ) -> Result<(SourceBatchCheck, Option<ReportImpact>)> {
        if self.disk_state || state.database().uses_cold_rows() {
            return Err(Error::new(
                "SOURCE_BATCH_CHECK_UNSUPPORTED",
                "source batch checks require memory-backed base rows",
            ));
        }
        let staged_limit = self.limits.max_staged_bytes.min(32 * 1_048_576);
        let mut summary = ReportImpact::default();
        let report_check = report.map(|target| ReportImpactCheck {
            target,
            summary: &mut summary,
            rows: None,
        });
        match state.prepare_source_check(request, staged_limit, report_check)? {
            DurablePreparation::Pending(candidate) => {
                let payload = self.frame_payload(&candidate, staged_limit)?;
                if self.workspace_key.is_some() {
                    Self::check_encrypted_staging(&candidate, payload.capacity(), staged_limit)?;
                }
                if let DurableReceipt::Source(receipt) = candidate.receipt() {
                    return Ok((
                        SourceBatchCheck::WouldApply(receipt.clone()),
                        report.map(|_| summary),
                    ));
                }
            }
            DurablePreparation::Existing(DurableReceipt::Source(receipt)) => {
                return Ok((SourceBatchCheck::AlreadyCommitted(receipt), None));
            }
            _ => {}
        }
        Err(Error::new(
            "INVARIANT_VIOLATION",
            "source check receipt is unavailable",
        ))
    }

    pub(super) fn journal_envelope_overhead(&self) -> usize {
        if self.workspace_key.is_some() {
            crate::privacy::JOURNAL_ENVELOPE_BYTES
        } else {
            0
        }
    }

    fn frame_payload(&self, candidate: &PreparedTransition, staged_limit: u64) -> Result<Vec<u8>> {
        let available = staged_limit.saturating_sub(candidate.staged_bytes_estimate());
        let payload_limit = self
            .max_payload_bytes
            .saturating_sub(self.journal_envelope_overhead());
        let payload = encode_transition_limited(candidate.transition(), payload_limit, available)?;
        if payload.len() > payload_limit {
            return Err(Error::new(
                "FRAME_LIMIT",
                "normalized payload exceeds new-write limit",
            ));
        }
        let frame_bytes = (payload.len() as u64).saturating_add(96);
        // The canonical payload and writer's complete encoded frame coexist.
        if candidate
            .staged_bytes_estimate()
            .saturating_add(payload.len() as u64)
            .saturating_add(frame_bytes)
            > staged_limit
        {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "journal serialization exceeds staged byte estimate",
            ));
        }
        Ok(payload)
    }

    fn check_encrypted_staging(
        candidate: &PreparedTransition,
        capacity: usize,
        staged_limit: u64,
    ) -> Result<()> {
        let staged = candidate
            .staged_bytes_estimate()
            .saturating_add((capacity as u64).saturating_mul(3).saturating_add(512));
        if staged > staged_limit {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "encrypted journal staging exceeds the available estimate",
            ));
        }
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.max_payload_bytes > MAX_FRAME_BYTES - 96 {
            return Err(Error::new(
                "INVALID_CONFIGURATION",
                "new payload limit exceeds the v1 frame bound",
            ));
        }
        if self.workspace_key.is_some() && self.group_commit {
            return Err(Error::new(
                "UNSUPPORTED_STORAGE_FORMAT",
                "encrypted storage uses individual journal commits",
            ));
        }
        Ok(())
    }

    pub(super) fn checkpoint_disk_reserve(&self, stored_checkpoint_bytes: u64) -> u64 {
        stored_checkpoint_bytes
            .saturating_add(self.max_payload_bytes as u64)
            .saturating_add(96)
            .max(self.minimum_free_bytes)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreLifecycle {
    Ready,
    ReconciliationRequired,
    Faulted,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitPoint {
    Prepared,
    BeforeAppend,
    Written,
    Synchronized,
    Published,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleCheck {
    BeforeStaging,
    BeforeMaintenance,
    BeforeAppend,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitSummary {
    pub commit: u64,
    pub work_units: u64,
    pub staged_bytes_estimate: u64,
    pub synchronized_elapsed_us: u64,
    pub published_elapsed_us: u64,
    pub operation_count: Option<u64>,
    pub changed_key_count: Option<u64>,
}

#[derive(Debug)]
pub enum CommitOutcome {
    Rejected(Error),
    Committed(DurableReceipt),
    Unknown(Error),
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RecoveryReport {
    pub checkpoint_work: crate::database::ReconstructionWork,
    pub last_commit: u64,
    pub replayed_frames: u64,
    pub repaired_tail_bytes: u64,
    pub quarantine_file: Option<StorageFile>,
}
type Observer = Box<dyn FnMut(CommitPoint, &DurableState) + Send>;
pub(super) type CheckpointObserver = Box<dyn FnMut(CheckpointPoint, &DurableState) + Send>;
/// A single owner serializes all mutations. The writer drops before the lock.
pub struct EngineStore<F: StorageFs = NativeFs> {
    pub(super) writer: JournalWriter<F::File>,
    pub(super) state: Arc<DurableState>,
    pub(super) published_state_bytes: u64,
    pub(super) published_wal_bytes: u64,
    pub(super) segment_root: Option<segments::SegmentRoot>,
    pub(super) checkpoint_segments: Option<segments::SegmentRoot>,
    pub(super) base_pins: Vec<Weak<segments::PinnedBase>>,
    pub(super) options: StoreOptions,
    report: RecoveryReport,
    pub(super) restore_status: Option<RestoreStatus>,
    pub(super) faulted: bool,
    pub(super) checkpoint_observer: Option<CheckpointObserver>,
    pub(super) checkpoint_size: crate::checkpoint::CheckpointSize,
    pub(super) checkpoint_summary: Option<crate::checkpoint::CheckpointSummary>,
    pub(super) last_checkpoint_profile: Option<CheckpointProfile>,
    data_sync_widths: [u64; MAX_GROUP_FRAMES],
    pub(super) observer: Option<Observer>,
    pub(super) capture_commit_summaries: bool,
    pub(super) commit_summary: Option<CommitSummary>,
    pub(super) directory: OwnedDirectory<F>,
}
impl EngineStore<NativeFs> {
    pub fn initialize(path: impl AsRef<Path>, instance: Id, options: StoreOptions) -> Result<Self> {
        Self::initialize_with_fs(NativeFs::new(path)?, instance, options)
    }
    pub fn open(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self> {
        Self::open_with_fs(NativeFs::new(path)?, options)
    }

    /// Check the locked identity before recovery can repair or write workspace files.
    pub fn open_expected_instance(
        path: impl AsRef<Path>,
        options: StoreOptions,
        expected: &Id,
    ) -> Result<Self> {
        Self::open_matching(NativeFs::new(path)?, options, Some(expected))
    }
}
impl<F: StorageFs> EngineStore<F> {
    pub fn initialize_with_fs(fs: F, instance: Id, options: StoreOptions) -> Result<Self> {
        options.validate()?;
        super::recover::empty_state(&options.limits)?;
        let directory = OwnedDirectory::initialize_mode(
            fs,
            instance,
            options.disk_state,
            options.workspace_key.as_deref(),
        )?;
        Self::recover(directory, options)
    }
    pub fn open_with_fs(fs: F, options: StoreOptions) -> Result<Self> {
        Self::open_matching(fs, options, None)
    }
    fn open_matching(fs: F, options: StoreOptions, expected: Option<&Id>) -> Result<Self> {
        options.validate()?;
        let directory = OwnedDirectory::open_with_budget(fs, options.limits.max_staged_bytes)?;
        if expected.is_some_and(|expected| expected != directory.instance_id()) {
            return Err(Error::new(
                "WORKSPACE_INSTANCE_MISMATCH",
                "the workspace does not match the expected instance",
            ));
        }
        let mut store = Self::recover(directory, options)?;
        if store.options.workspace_key.is_some()
            && store.report.replayed_frames != 0
            && store.restore_status.is_none()
        {
            match store.checkpoint() {
                CheckpointOutcome::Completed(_) => {}
                CheckpointOutcome::Rejected(error) | CheckpointOutcome::Unknown(error) => {
                    return Err(error);
                }
            }
        }
        Ok(store)
    }
    pub(super) fn recover(
        mut directory: OwnedDirectory<F>,
        mut options: StoreOptions,
    ) -> Result<Self> {
        let (state, writer, report, checkpoint_summary, segment_root, checkpoint_segments) =
            super::recover::recover(&mut directory, &options)?;
        options.disk_state = segment_root.is_some();
        if options.disk_state {
            options.group_commit = false;
        }
        if matches!(
            directory.metadata.manifest.manifest_contents(),
            MetadataRecord::ManifestV5(_)
        ) {
            // A previous attempt may have replaced the manifest before its
            // directory synchronization returned. Stabilize it before use.
            directory.fs.sync_dir(StorageDir::Root)?;
        }
        let checkpoint_size =
            crate::checkpoint::CheckpointSize::new(&state, options.limits.max_staged_bytes)?;
        let published_state_bytes = state.state_bytes_estimate();
        if published_state_bytes.saturating_add(checkpoint_size.estimated_bytes())
            > options.limits.max_state_bytes
        {
            return Err(Error::new(
                "RECOVERY_RESOURCE_INCOMPATIBLE",
                "checkpoint size metadata exceeds state estimate",
            ));
        }
        let restore_status = directory.restore_status.clone();
        Ok(Self {
            restore_status,
            checkpoint_size,
            published_state_bytes,
            published_wal_bytes: writer.position(),
            writer,
            state: Arc::new(state),
            segment_root,
            checkpoint_segments,
            base_pins: Vec::new(),
            options,
            report,
            faulted: false,
            observer: None,
            capture_commit_summaries: false,
            commit_summary: None,
            checkpoint_observer: None,
            checkpoint_summary: Some(checkpoint_summary),
            last_checkpoint_profile: None,
            data_sync_widths: [0; MAX_GROUP_FRAMES],
            directory,
        })
    }
    pub fn create_table(&mut self, id: Id, definition: TableDefinition) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_table(id, definition);
        self.commit(prepared)
    }
    pub fn register_view(&mut self, id: Id, name: Identifier, sql: String) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_view(id, name, sql);
        self.commit(prepared)
    }
    pub fn apply_view_lifecycle(&mut self, request: ViewLifecycleRequest) -> CommitOutcome {
        self.apply_view_lifecycle_controlled(request, |_| Ok(()))
    }
    /// Control checks can refuse new work before append starts. An exact
    /// retained receipt requires none of these admission checks.
    pub fn apply_view_lifecycle_controlled(
        &mut self,
        request: ViewLifecycleRequest,
        mut check: impl FnMut(LifecycleCheck) -> Result<()>,
    ) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = if let Some(root) = &self.segment_root {
            let mut limits =
                segments::SegmentLimits::default().with_key(self.options.workspace_key.as_deref());
            limits.max_working_bytes = limits
                .max_working_bytes
                .min(self.options.limits.max_staged_bytes / 4);
            let fs = &mut self.directory.fs;
            self.state.prepare_view_lifecycle_mode(
                request,
                false,
                Some((
                    limits.max_working_bytes,
                    &mut |table, schema, version, emit| {
                        root.visit_base_rows(fs, table, schema, version, limits, emit)
                    },
                )),
                || check(LifecycleCheck::BeforeStaging),
            )
        } else {
            self.state
                .prepare_view_lifecycle_mode(request, false, None, || {
                    check(LifecycleCheck::BeforeStaging)
                })
        };
        self.commit_guarded(prepared, check)
    }
    pub fn register_producer(
        &mut self,
        id: Id,
        definition: RegistrationDefinition,
    ) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_producer(id, definition);
        self.commit(prepared)
    }
    pub fn submit(&mut self, id: &Id, sequence: u64, request: Request) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = if self.state.database().uses_cold_rows() {
            self.prepare_cold_submit(id, None, sequence, request)
        } else {
            self.state.prepare_submit(id, sequence, request)
        };
        self.commit(prepared)
    }
    pub fn register_source(&mut self, source: Id, definition: SourceDefinition) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self
            .state
            .prepare_source_registration(source, definition, false);
        self.commit(prepared)
    }
    pub fn submit_source(&mut self, request: SourceBatch) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_source_batch(request, false);
        self.commit(prepared)
    }
    pub fn source_status(&self, id: &Id, partition: u32) -> Result<SourceStatus> {
        self.state.source_status(id, partition)
    }
    pub fn apply_source_control(&mut self, request: SourceControl) -> CommitOutcome {
        self.apply_source_control_at_cut(request, None)
    }

    pub fn apply_source_control_at_cut(
        &mut self,
        request: SourceControl,
        checked: Option<(DecimalU64, bool)>,
    ) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_source_control_at_cut(request, checked);
        self.commit(prepared)
    }
    pub fn source_clock(&self, id: &Id) -> Result<SourceClock> {
        self.state.source_clock(id)
    }
    pub fn apply_rolling_clock(&mut self, request: RollingClock) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_rolling_clock(request, false);
        self.commit(prepared)
    }
    pub fn apply_schema_migration(&mut self, request: AddColumnRequest) -> CommitOutcome {
        self.apply_schema_migration_controlled(request, |_| Ok(()))
    }
    pub fn apply_schema_migration_controlled(
        &mut self,
        request: AddColumnRequest,
        mut check: impl FnMut(LifecycleCheck) -> Result<()>,
    ) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self
            .state
            .prepare_schema_migration(request, false, || check(LifecycleCheck::BeforeStaging));
        self.commit_guarded(prepared, check)
    }
    pub fn apply_producer_slot(&mut self, request: ProducerSlotRequest) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = self.state.prepare_producer_slot(request);
        self.commit(prepared)
    }
    pub fn submit_in_slot(
        &mut self,
        key: ProducerSlotKey,
        sequence: u64,
        request: Request,
    ) -> CommitOutcome {
        if self.restore_status.is_some() {
            return CommitOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return faulted();
        }
        let prepared = if self.state.database().uses_cold_rows() {
            match self.state.slot_producer(key).cloned() {
                Ok(producer) => self.prepare_cold_submit(&producer, Some(key), sequence, request),
                Err(error) => Err(error),
            }
        } else {
            self.state.prepare_submit_in_slot(key, sequence, request)
        };
        self.commit(prepared)
    }

    fn prepare_cold_submit(
        &mut self,
        id: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
    ) -> Result<DurablePreparation> {
        let root = self
            .segment_root
            .as_ref()
            .ok_or_else(|| Error::new("COLD_STORAGE_REQUIRED", "cold base has no segment root"))?;
        let state = &self.state;
        let fs = &mut self.directory.fs;
        state.prepare_cold_submit(
            id,
            slot,
            sequence,
            request,
            &mut |state, batch, budget| {
                root.load_base_before(
                    fs,
                    state,
                    batch,
                    budget,
                    self.options.workspace_key.as_deref(),
                )
            },
            false,
        )
    }
    pub(super) fn observe(&mut self, point: CommitPoint) {
        if let Some(observer) = &mut self.observer {
            observer(point, &self.state);
        }
    }
    pub(super) fn frame(
        &self,
        candidate: &PreparedTransition,
        previous_commit: u64,
    ) -> Result<Frame> {
        let payload = self
            .options
            .frame_payload(candidate, self.options.limits.max_staged_bytes)?;
        let manifest = self.directory.metadata().current();
        Ok(Frame {
            kind: candidate.transition().kind(),
            instance: super::recover::instance_bytes(self.directory.instance_id()),
            generation: manifest.wal.generation.get(),
            commit: candidate.receipt().commit(),
            previous_commit,
            payload,
        })
    }
    fn commit(&mut self, prepared: Result<DurablePreparation>) -> CommitOutcome {
        self.commit_guarded(prepared, |_| Ok(()))
    }
    fn commit_guarded(
        &mut self,
        prepared: Result<DurablePreparation>,
        mut check: impl FnMut(LifecycleCheck) -> Result<()>,
    ) -> CommitOutcome {
        let candidate = match prepared {
            Err(error) => return CommitOutcome::Rejected(error),
            Ok(DurablePreparation::Existing(receipt)) => return CommitOutcome::Committed(receipt),
            Ok(DurablePreparation::Pending(candidate)) => candidate,
        };
        let observation = self.capture_commit_summaries.then(|| {
            (
                Instant::now(),
                candidate.work_units(),
                candidate.staged_bytes_estimate(),
            )
        });
        self.observe(CommitPoint::Prepared);
        let mut frame = match self.frame(&candidate, self.state.commit()) {
            Ok(frame) => frame,
            Err(error) => return CommitOutcome::Rejected(error),
        };
        if let Err(error) = check(LifecycleCheck::BeforeMaintenance) {
            return CommitOutcome::Rejected(error);
        }
        let (candidate, next_segment_root) = if let Some(root) = &self.segment_root {
            let budget = self
                .options
                .limits
                .max_staged_bytes
                .saturating_sub(candidate.staged_bytes_estimate());
            let mut limits =
                segments::SegmentLimits::default().with_key(self.options.workspace_key.as_deref());
            limits.max_working_bytes = limits
                .max_working_bytes
                .min(budget.saturating_sub(frame.payload.capacity() as u64));
            if !candidate.changes().is_empty() {
                let checkpoint = match self.checkpoint_size.bytes_with_root(budget, Some(root)) {
                    Ok(bytes) => bytes,
                    Err(error) => return CommitOutcome::Rejected(error),
                };
                let reserve = checkpoint
                    .saturating_add(self.options.max_payload_bytes as u64)
                    .saturating_add(96)
                    .max(self.options.minimum_free_bytes);
                limits.max_staged_disk_bytes = match self.directory.fs.available_space() {
                    Ok(free) if free > reserve => free - reserve,
                    Ok(_) => return CommitOutcome::Rejected(super::maintenance::capacity()),
                    Err(error) => return CommitOutcome::Rejected(error),
                };
            }
            let (next, replaced) = match root.stage_base_changes(
                &mut self.directory.fs,
                &self.state,
                frame.commit,
                candidate.changes(),
                limits,
                segments::RootLimits::with_bytes(self.options.limits.max_live_segment_bytes),
            ) {
                Ok(root) => root,
                Err(error) => return CommitOutcome::Rejected(error),
            };
            let added = next
                .references()
                .partition_point(|reference| reference.identity.commit < frame.commit);
            frame = match segments::bind_commit(
                frame,
                &next,
                &replaced,
                &next.references()[added..],
                self.options
                    .max_payload_bytes
                    .saturating_sub(self.journal_envelope_overhead()),
                budget,
            ) {
                Ok(bound) => bound,
                Err(error) => return CommitOutcome::Rejected(error),
            };
            // The canonical bytes must also fit the owner’s restart path.
            // Drop the first private candidate before reconstructing it.
            drop(candidate);
            let held = ((frame.payload.capacity() + std::mem::size_of_val(&frame)) as u64)
                .saturating_add(self.state.estimated_clone_bytes());
            if held > self.options.limits.max_staged_bytes {
                return CommitOutcome::Rejected(Error::new(
                    "MEMORY_LIMIT",
                    "segment readback exceeds the staged byte estimate",
                ));
            }
            let mut replay = self.state.as_ref().clone();
            match super::recover::prepare_record(
                &mut self.directory.fs,
                Some(root),
                &mut replay,
                &frame,
                held,
                &self.options.limits,
                super::recover::FrameKeys {
                    key: self.options.workspace_key.as_deref(),
                    stored: false,
                },
            ) {
                Ok((verified, Some(observed))) if observed.references() == next.references() => {
                    (Box::new(verified), Some(observed))
                }
                Ok(_) => return CommitOutcome::Rejected(super::authority::corrupt()),
                Err(error) => return CommitOutcome::Rejected(error),
            }
        } else {
            (candidate, None)
        };
        let future_size =
            match self.maintain_before_append(&candidate, &mut frame, next_segment_root.as_ref()) {
                Ok(size) => size,
                Err(error) => return CommitOutcome::Rejected(error),
            };
        if let Some(key) = &self.options.workspace_key {
            if let Err(error) = StoreOptions::check_encrypted_staging(
                &candidate,
                frame.payload.capacity(),
                self.options.limits.max_staged_bytes,
            ) {
                return CommitOutcome::Rejected(error);
            }
            frame = match key.seal_frame(frame, self.options.max_payload_bytes) {
                Ok(frame) => frame,
                Err(error) => return CommitOutcome::Rejected(error),
            };
        }
        self.observe(CommitPoint::BeforeAppend);
        if let Err(error) = check(LifecycleCheck::BeforeAppend) {
            return CommitOutcome::Rejected(error);
        }
        // Remains armed if a callback or publication unwinds after append begins.
        self.faulted = true;
        let state = &self.state;
        let observer = &mut self.observer;
        if let Err(error) = self.writer.append_sync_observed(&frame, || {
            if let Some(observer) = observer {
                observer(CommitPoint::Written, state);
            }
        }) {
            if self.writer.status() == WriterStatus::Ready {
                self.faulted = false;
                return CommitOutcome::Rejected(error);
            }
            return CommitOutcome::Unknown(error);
        }
        if matches!(candidate.receipt(), DurableReceipt::Data(_)) {
            self.record_data_sync(1);
        }
        let observation =
            observation.map(|(start, work, bytes)| (start, work, bytes, elapsed_us(start)));
        self.observe(CommitPoint::Synchronized);
        let state_bytes = candidate.state_bytes_estimate();
        let (next, receipt) = match self.state.complete(*candidate) {
            Ok(published) => published,
            Err(_) => {
                return CommitOutcome::Unknown(Error::new(
                    "OUTCOME_UNKNOWN",
                    "synchronized transition needs recovery before publication",
                ));
            }
        };
        self.state = Arc::new(next);
        self.published_state_bytes = state_bytes;
        self.published_wal_bytes = self.writer.position();
        self.segment_root = next_segment_root;
        self.checkpoint_size = future_size;
        self.faulted = false;
        self.commit_summary = observation.map(
            |(start, work_units, staged_bytes_estimate, synchronized_elapsed_us)| {
                let (operation_count, changed_key_count) = match &receipt {
                    DurableReceipt::Data(data) => (
                        Some(data.operation_count.get()),
                        Some(data.changed_key_count.get()),
                    ),
                    _ => (None, None),
                };
                CommitSummary {
                    commit: receipt.commit(),
                    work_units,
                    staged_bytes_estimate,
                    synchronized_elapsed_us,
                    published_elapsed_us: elapsed_us(start),
                    operation_count,
                    changed_key_count,
                }
            },
        );
        self.observe(CommitPoint::Published);
        CommitOutcome::Committed(receipt)
    }
    pub fn database(&self) -> &crate::database::Database {
        self.state.database()
    }
    /// A complete published cut. The serving layer limits simultaneous pins.
    pub fn pin_read_state(&self) -> Arc<DurableState> {
        Arc::clone(&self.state)
    }
    pub fn set_commit_summaries(&mut self, enabled: bool) {
        self.capture_commit_summaries = enabled;
        if !enabled {
            self.commit_summary = None;
        }
    }
    /// Take the latest unconsumed successful commit observation in this run.
    pub fn take_commit_summary(&mut self) -> Option<CommitSummary> {
        self.commit_summary.take()
    }
    pub fn catalog_operations(&self) -> impl ExactSizeIterator<Item = &Transition> {
        self.state.catalog_operations()
    }
    pub fn current_table_definition(&self, table_id: &Id) -> Result<TableDefinition> {
        self.state.current_table_definition(table_id)
    }
    pub fn table_schema_version(&self, table_id: &Id) -> Result<DecimalU64> {
        self.state.table_schema_version(table_id)
    }
    pub fn schema_migration_receipt(
        &self,
        request: &AddColumnRequest,
    ) -> Result<Option<&SchemaMigrationReceipt>> {
        self.state.schema_migration_receipt(request)
    }
    pub fn producer_count(&self) -> usize {
        self.state.producer_count()
    }
    pub fn options(&self) -> &StoreOptions {
        &self.options
    }
    pub fn checkpoint_generation(&self) -> GenerationReference {
        self.directory.metadata.current()
    }
    pub fn instance_id(&self) -> &Id {
        self.directory.instance_id()
    }
    pub fn published_commit(&self) -> u64 {
        self.state.commit()
    }
    /// Logical bytes charged to this published state under the configured limits.
    pub fn published_state_bytes_estimate(&self) -> u64 {
        self.published_state_bytes
    }
    /// The state admission estimate including the retained checkpoint size index.
    pub fn published_state_budget_bytes_estimate(&self) -> u64 {
        self.published_state_bytes
            .saturating_add(self.checkpoint_size.estimated_bytes())
    }
    /// Header and committed frame prefix covered by the current published cut.
    pub fn published_active_wal_bytes(&self) -> u64 {
        self.published_wal_bytes
    }

    /// Counts data-frame synchronizations by width since this store opened.
    pub fn data_sync_widths(&self) -> &[u64; MAX_GROUP_FRAMES] {
        &self.data_sync_widths
    }

    pub(super) fn record_data_sync(&mut self, frames: usize) {
        let count = &mut self.data_sync_widths[frames - 1];
        *count = count.saturating_add(1);
    }
    pub fn base_snapshot(&self) -> Result<Vec<crate::database::BaseSnapshot>> {
        self.state.database().base_snapshot()
    }
    pub fn lifecycle(&self) -> StoreLifecycle {
        if self.faulted {
            StoreLifecycle::Faulted
        } else if self.restore_status.is_some() {
            StoreLifecycle::ReconciliationRequired
        } else {
            StoreLifecycle::Ready
        }
    }
    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.report
    }
    pub fn snapshot(&self, id: &str) -> Result<Snapshot> {
        self.state.database().snapshot(id)
    }
    pub fn producer_status(&self, id: &Id) -> Result<ProducerStatus> {
        self.state.producer_status(id)
    }
    pub fn producer_status_in_slot(&self, key: ProducerSlotKey) -> Result<ProducerStatus> {
        self.state.producer_status_in_slot(key)
    }
    pub fn producer_slots(&self) -> impl ExactSizeIterator<Item = &ProducerSlotPayload> {
        self.state.producer_slots()
    }
    pub fn producer_inventory(&self) -> impl Iterator<Item = ProducerInventoryEntry<'_>> {
        self.state.producer_inventory()
    }
    pub fn producer_label(&self, id: &Id) -> Option<&str> {
        self.state.producer_label(id)
    }
    pub fn producer_labels(&self) -> impl Iterator<Item = (&Id, &str)> {
        self.state.producer_labels()
    }
    pub fn set_observer(
        &mut self,
        observer: impl FnMut(CommitPoint, &DurableState) + Send + 'static,
    ) {
        self.observer = Some(Box::new(observer));
    }
}

pub(super) fn elapsed_us(start: Instant) -> u64 {
    start.elapsed().as_micros().try_into().unwrap_or(u64::MAX)
}

pub(super) fn faulted() -> CommitOutcome {
    CommitOutcome::Rejected(Error::new(
        "WRITER_FAULTED",
        "recovery is required before further writes",
    ))
}
