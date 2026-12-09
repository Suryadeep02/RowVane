//! Locked stopped-source inspection. This path never obtains a WAL write handle.
use super::recover::{
    FrameKeys, decode_protected_frame, empty_state, instance_bytes, prepare_record, resource_error,
    validate_tail_payload,
};
use super::*;
use crate::{
    Error, Result,
    durable::{DurableState, Id, ProducerStatus},
    journal::{FrameContext, ScanReport, scan_journal_limited_observed},
    limits::Limits,
};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::Arc,
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdSourceReport {
    pub instance_id: Id,
    pub commit: u64,
    pub logical_sha256: String,
    pub derived_sha256: String,
    pub valid_wal_bytes: u64,
    pub incomplete_tail_bytes: u64,
    pub replayed_frames: u64,
}

#[derive(Debug, Default, serde::Serialize)]
pub struct ArtifactUsage {
    pub files: u64,
    pub bytes: u64,
}

#[derive(Debug, Default, serde::Serialize)]
pub struct RetentionInventory {
    pub active_checkpoint: ArtifactUsage,
    pub active_wal: ArtifactUsage,
    pub previous_recovery: ArtifactUsage,
    pub pending_retirement: ArtifactUsage,
    pub active_segments: ArtifactUsage,
    pub other_segments: ArtifactUsage,
    pub diagnostics: ArtifactUsage,
    pub unreferenced_history: ArtifactUsage,
    pub staging: ArtifactUsage,
    pub producer_retry_payloads: usize,
    pub unclassified_entries: usize,
    pub verified_recovery_eligible_for_compaction: bool,
}
pub struct ColdSource<F: StorageFs = NativeFs> {
    // The lock remains owned through the last source read (including backup).
    directory: OwnedDirectory<F>,
    state: DurableState,
    segment_root: Option<segments::SegmentRoot>,
    report: ColdSourceReport,
    #[cfg_attr(not(unix), allow(dead_code))]
    limits: Limits,
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(super) key: Option<Arc<crate::privacy::WorkspaceKey>>,
}
fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "read-only history inspection failed; preserve source files",
    )
}
impl ColdSource<NativeFs> {
    pub fn open(path: impl AsRef<Path>, limits: Limits) -> Result<Self> {
        Self::open_with_fs(NativeFs::new(path)?, limits)
    }
    pub fn open_with_options(path: impl AsRef<Path>, options: &StoreOptions) -> Result<Self> {
        options.validate()?;
        Self::open_with_fs_key(
            NativeFs::new(path)?,
            options.limits.clone(),
            options.workspace_key.clone(),
        )
    }
    #[cfg(unix)]
    pub fn source_path(&self) -> &Path {
        self.directory.fs.root_path()
    }
}
impl<F: StorageFs> ColdSource<F> {
    pub fn content_sha256(&mut self) -> Result<String> {
        let Some(root) = &self.segment_root else {
            return Ok(self.report.logical_sha256.clone());
        };
        let limits = self.limits.max_staged_bytes.saturating_sub(8192);
        let logical = crate::checkpoint::write_checkpoint_with_root(
            &mut std::io::sink(),
            self.directory.instance_id(),
            &self.state,
            Some(&root.without_segments()),
            crate::checkpoint::CheckpointBudget {
                max_staged_bytes: limits,
            },
        )?;
        let mut hash = Sha256::new();
        hash.update(b"rowvane live disk state comparison v1\0");
        hash.update(logical.logical_sha256.as_bytes());
        let mut read = segments::SegmentLimits::default().with_key(self.key.as_deref());
        read.max_working_bytes = read.max_working_bytes.min(limits);
        for (table, _) in self.state.checkpoint_source().checkpoint_tables() {
            let id = Id::new(table)?;
            hash.update(table.as_bytes());
            root.visit_base_rows(
                &mut self.directory.fs,
                table,
                self.state.database().table_schema(table)?,
                self.state.table_schema_version(&id)?.get(),
                read,
                &mut |row| {
                    hash.update([1]);
                    serde_json::to_writer(&mut hash, row).map_err(|_| super::authority::corrupt())
                },
            )?;
            hash.update([0]);
        }
        Ok(format!("{:x}", hash.finalize()))
    }

    pub fn retention_inventory(&mut self) -> Result<RetentionInventory> {
        let authority = &self.directory.metadata;
        let current = authority.current();
        let checkpoint = current
            .checkpoint
            .storage_file(current.wal.generation.get())?;
        let wal = StorageFile::Wal(current.wal.generation.get());
        let previous = authority
            .previous()
            .map(|previous| {
                Ok::<_, Error>([
                    previous
                        .checkpoint
                        .storage_file(previous.wal.generation.get())?,
                    StorageFile::Wal(previous.wal.generation.get()),
                ])
            })
            .transpose()?;
        let mut retiring = Vec::new();
        if let MetadataRecord::ManifestV3(base) = authority.manifest.base_manifest() {
            for entry in &base.retiring {
                let previous = &entry.generation;
                retiring.push(
                    previous
                        .checkpoint
                        .storage_file(previous.wal.generation.get())?,
                );
                retiring.push(StorageFile::Wal(previous.wal.generation.get()));
            }
        }
        let mut usage = RetentionInventory {
            producer_retry_payloads: self
                .producer_inventory()
                .filter(|producer| producer.latest_request_sha256.is_some())
                .count(),
            verified_recovery_eligible_for_compaction: authority.sealed_previous().is_some()
                && self.restore_status().is_none(),
            ..RetentionInventory::default()
        };
        let limit = usize::try_from(self.limits.max_staged_bytes / 1024)
            .unwrap_or(usize::MAX)
            .min(4096);
        for directory in [
            StorageDir::Root,
            StorageDir::Checkpoints,
            StorageDir::Wal,
            StorageDir::Staging,
            StorageDir::Diagnostics,
            StorageDir::Segments,
        ] {
            if directory == StorageDir::Segments && self.segment_root.is_none() {
                continue;
            }
            for entry in self.directory.fs.inventory(directory, limit)? {
                if entry.kind == StorageEntryKind::Directory
                    && directory == StorageDir::Root
                    && [
                        StorageDir::Checkpoints,
                        StorageDir::Wal,
                        StorageDir::Staging,
                        StorageDir::Diagnostics,
                        StorageDir::Segments,
                    ]
                    .iter()
                    .any(|known| entry.name == known.relative())
                {
                    continue;
                }
                let Some(file) = entry.file.filter(|_| entry.kind == StorageEntryKind::File) else {
                    usage.unclassified_entries += 1;
                    continue;
                };
                let bucket = match file {
                    file if file == checkpoint => &mut usage.active_checkpoint,
                    file if file == wal => &mut usage.active_wal,
                    file if previous.is_some_and(|required| required.contains(&file)) => {
                        &mut usage.previous_recovery
                    }
                    file if retiring.contains(&file) => &mut usage.pending_retirement,
                    StorageFile::Checkpoint(_)
                    | StorageFile::CheckpointGeneration { .. }
                    | StorageFile::Wal(_) => &mut usage.unreferenced_history,
                    StorageFile::Segment { commit, ordinal } => {
                        if self
                            .segment_root
                            .as_ref()
                            .is_some_and(|root| root.contains(commit, ordinal))
                        {
                            &mut usage.active_segments
                        } else {
                            &mut usage.other_segments
                        }
                    }
                    StorageFile::TailQuarantine { .. } => &mut usage.diagnostics,
                    StorageFile::IdentityTemp
                    | StorageFile::ManifestTemp
                    | StorageFile::ManifestAttempt { .. }
                    | StorageFile::CheckpointTemp(_)
                    | StorageFile::CheckpointAttempt { .. }
                    | StorageFile::SegmentAttempt { .. } => &mut usage.staging,
                    StorageFile::Identity
                    | StorageFile::Manifest
                    | StorageFile::Lock
                    | StorageFile::RestoreRequired => continue,
                };
                let bytes = self
                    .directory
                    .fs
                    .open_readonly(file)?
                    .seek(SeekFrom::End(0))
                    .map_err(|_| io_error())?;
                bucket.files += 1;
                bucket.bytes = bucket.bytes.checked_add(bytes).ok_or_else(|| {
                    Error::new(
                        "COUNTER_OVERFLOW",
                        "retained artifact byte count overflowed",
                    )
                })?;
            }
        }
        Ok(usage)
    }

    #[cfg(unix)]
    pub(super) fn into_backup_parts(self) -> (OwnedDirectory<F>, ColdSourceReport, Limits) {
        drop(self.state);
        (self.directory, self.report, self.limits)
    }
    pub fn open_with_fs(fs: F, limits: Limits) -> Result<Self> {
        Self::open_with_fs_key(fs, limits, None)
    }

    pub(super) fn open_with_fs_key(
        fs: F,
        limits: Limits,
        key: Option<Arc<crate::privacy::WorkspaceKey>>,
    ) -> Result<Self> {
        let mut directory = OwnedDirectory::open_readonly_with_budget(fs, limits.max_staged_bytes)?;
        let InspectedHistory {
            segment_root,
            state,
            checkpoint_summary,
            scan,
            wal_cut,
            ..
        } = inspect_history(&mut directory, &limits, key.as_deref())?;
        let incomplete_tail_bytes = scan.incomplete_tail.len() as u64;
        let replayed_frames = scan.frames_replayed;
        drop(scan.incomplete_tail);
        let summary = if state.commit() == checkpoint_summary.cut {
            checkpoint_summary
        } else {
            crate::checkpoint::write_checkpoint_with_root(
                &mut std::io::sink(),
                directory.instance_id(),
                &state,
                segment_root.as_ref(),
                crate::checkpoint::CheckpointBudget {
                    max_staged_bytes: limits.max_staged_bytes.saturating_sub(8192),
                },
            )
            .map_err(resource_error)?
        };
        let report = ColdSourceReport {
            instance_id: directory.instance_id().clone(),
            commit: state.commit(),
            logical_sha256: summary.logical_sha256,
            derived_sha256: summary.derived_sha256,
            valid_wal_bytes: wal_cut,
            incomplete_tail_bytes,
            replayed_frames,
        };
        Ok(Self {
            directory,
            state,
            segment_root,
            report,
            limits,
            key,
        })
    }
    pub fn report(&self) -> &ColdSourceReport {
        &self.report
    }
    pub fn workspace_key(&self) -> Option<&Arc<crate::privacy::WorkspaceKey>> {
        self.key.as_ref()
    }
    pub fn uses_disk_state(&self) -> bool {
        self.segment_root.is_some()
    }
    pub fn base_snapshot(&self) -> Result<Vec<crate::database::BaseSnapshot>> {
        self.state.database().base_snapshot()
    }
    pub fn visit_base_rows(
        &mut self,
        table: &Id,
        mut emit: impl FnMut(&crate::Row) -> Result<()>,
    ) -> Result<()> {
        let database = self.state.database();
        match &self.segment_root {
            Some(root) => {
                let mut limits = segments::SegmentLimits::default().with_key(self.key.as_deref());
                limits.max_working_bytes =
                    limits.max_working_bytes.min(self.limits.max_staged_bytes);
                root.visit_base_rows(
                    &mut self.directory.fs,
                    table.as_str(),
                    database.table_schema(table.as_str())?,
                    self.state.table_schema_version(table)?.get(),
                    limits,
                    &mut emit,
                )
            }
            None => database
                .table_rows(table.as_str())?
                .values()
                .try_for_each(emit),
        }
    }
    pub fn snapshot(&self, id: &str) -> Result<crate::database::Snapshot> {
        self.state.database().snapshot(id)
    }
    pub fn snapshot_ref<'a>(&'a self, id: &'a str) -> Result<crate::database::SnapshotRef<'a>> {
        self.state.database().snapshot_ref(id)
    }
    pub fn catalog_reports(&self) -> impl Iterator<Item = (&Id, &crate::Identifier, u64)> {
        self.state
            .catalog_views()
            .map(|(view_id, view, generation)| (view_id, &view.name, generation))
    }
    pub fn source_inventory(&self) -> Result<Vec<crate::durable::SourceInventoryEntry<'_>>> {
        self.state.source_inventory()
    }
    pub fn source_clock(&self, id: &Id) -> Result<crate::durable::SourceClock> {
        self.state.source_clock(id)
    }

    pub fn source_rolling_clock(
        &self,
        id: &Id,
    ) -> Result<Option<crate::durable::RollingClockPosition>> {
        self.state.source_rolling_clock(id)
    }
    pub fn producer_status(&self, id: &Id) -> Result<ProducerStatus> {
        self.state.producer_status(id)
    }
    pub fn producer_slots(
        &self,
    ) -> impl ExactSizeIterator<Item = &crate::durable::ProducerSlotPayload> {
        self.state.producer_slots()
    }
    pub fn producer_inventory(
        &self,
    ) -> impl Iterator<Item = crate::durable::ProducerInventoryEntry<'_>> {
        self.state.producer_inventory()
    }
    pub fn restore_status(&self) -> Option<&RestoreStatus> {
        self.directory.restore_status.as_ref()
    }
    pub fn write_authority(&self) -> Option<&ReconciledWriteAuthority> {
        match self.directory.metadata.manifest.manifest_contents() {
            MetadataRecord::ManifestV5(manifest) => Some(&manifest.authority),
            _ => None,
        }
    }
    pub fn instance_id(&self) -> &Id {
        self.directory.instance_id()
    }
}
pub(super) struct InspectedHistory {
    pub(super) segment_root: Option<segments::SegmentRoot>,
    pub(super) checkpoint_segments: Option<segments::SegmentRoot>,
    pub state: DurableState,
    pub checkpoint_summary: crate::checkpoint::CheckpointSummary,
    pub checkpoint_work: crate::database::ReconstructionWork,
    pub scan: ScanReport,
    pub wal_cut: u64,
    pub verified_hash: Sha256,
}
pub(super) fn inspect_history<F: StorageFs>(
    directory: &mut OwnedDirectory<F>,
    limits: &Limits,
    key: Option<&crate::privacy::WorkspaceKey>,
) -> Result<InspectedHistory> {
    let MetadataRecord::Identity(identity) = &directory.metadata.identity else {
        return Err(super::authority::corrupt());
    };
    let segmented = matches!(identity.format_version.get(), 2 | 4);
    match (&identity.key_proof, key) {
        (Some(proof), Some(key)) => {
            key.validate_proof(instance_bytes(&identity.instance_id), segmented, proof)?
        }
        (Some(_), None) => return Err(crate::privacy::key_required()),
        (None, Some(_)) => {
            return Err(Error::new(
                "ENCRYPTION_MODE_MISMATCH",
                "workspace uses plain storage",
            ));
        }
        (None, None) => {}
    }
    super::authority::verify_manifest_authentication(&directory.metadata.manifest, key)?;
    let manifest = directory.metadata().current();
    let checkpoint_file = manifest
        .checkpoint
        .storage_file(manifest.wal.generation.get())?;
    let checkpoint_zero = checkpoint_file == StorageFile::Checkpoint(0);
    let sealed_segments = if segmented {
        verify_sealed_segments(directory, limits, key)?
    } else {
        None
    };
    let mut segment_root = if segmented && checkpoint_zero {
        Some(segments::SegmentRoot::empty(
            directory.instance_id().clone(),
        ))
    } else {
        None
    };
    let generation = manifest.wal.generation.get();
    let context = FrameContext {
        instance: instance_bytes(directory.instance_id()),
        generation,
        next_commit: manifest.wal.first_commit.get(),
    };
    let header = directory.wal_header_bytes();
    let mut verified_hash = Sha256::new();
    verified_hash.update(encode_metadata(&directory.metadata().wal_header)?);
    let mut checkpoint_work = crate::database::ReconstructionWork::default();
    let (mut state, checkpoint_summary) = if checkpoint_zero {
        use sha2::{Digest, Sha256};
        let empty_digest = |domain: &[u8]| {
            let mut hash = Sha256::new();
            hash.update(domain);
            hash.update(instance_bytes(directory.instance_id()));
            hash.update(0u64.to_le_bytes());
            format!("{:x}", hash.finalize())
        };
        let mut state = empty_state(limits)?;
        if segmented {
            state.evict_base_rows();
        }
        let disk_digests = if segmented {
            Some(crate::checkpoint::write_checkpoint_with_root(
                &mut std::io::sink(),
                directory.instance_id(),
                &state,
                segment_root.as_ref(),
                crate::checkpoint::CheckpointBudget {
                    max_staged_bytes: limits.max_staged_bytes,
                },
            )?)
        } else {
            None
        };
        let (logical_sha256, derived_sha256) = disk_digests.map_or_else(
            || {
                (
                    empty_digest(b"rowvane-logical-state-v1\0"),
                    empty_digest(b"rowvane-derived-state-v1\0"),
                )
            },
            |summary| (summary.logical_sha256, summary.derived_sha256),
        );
        (
            state,
            crate::checkpoint::CheckpointSummary {
                cut: 0,
                bytes: directory.checkpoint_bytes,
                records: 0,
                rows: 0,
                logical_sha256,
                derived_sha256,
                file_sha256: manifest.checkpoint.sha256.clone(),
            },
        )
    } else {
        let mut file = directory.fs.open_readonly(checkpoint_file)?;
        let ((state, summary, work, root), stored) = read_store_checkpoint(
            &mut file,
            directory,
            manifest.checkpoint.commit.get(),
            limits.clone(),
            key,
        )?;
        if stored.sha256 != manifest.checkpoint.sha256 || stored.bytes != directory.checkpoint_bytes
        {
            return Err(super::authority::corrupt());
        }
        if root.is_some() != segmented || state.database().uses_cold_rows() != segmented {
            return Err(super::authority::corrupt());
        }
        if let Some(sealed) = &sealed_segments
            && root
                .as_ref()
                .is_none_or(|root| root.references() != sealed.end.references())
        {
            return Err(super::authority::corrupt());
        }
        segment_root = root;
        checkpoint_work = work;
        (state, summary)
    };
    let checkpoint_segments = segment_root.clone();
    let mut wal = directory.fs.open_readonly(StorageFile::Wal(generation))?;
    wal.seek(SeekFrom::Start(header)).map_err(|_| io_error())?;
    let scan = if directory.metadata().exhausted() {
        let mut byte = [0; 1];
        loop {
            match wal.read(&mut byte) {
                Ok(0) => break,
                Ok(_) => {
                    return Err(Error::new(
                        "CORRUPT_JOURNAL",
                        "bytes follow an exhausted checkpoint root",
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(io_error()),
            }
        }
        ScanReport {
            last_commit: u64::MAX,
            valid_bytes: 0,
            frames_replayed: 0,
            incomplete_tail: Vec::new(),
        }
    } else {
        scan_journal_limited_observed(
            &mut wal,
            context,
            limits.max_staged_bytes,
            |frame| {
                let held = (frame.payload.capacity() + std::mem::size_of_val(frame)) as u64;
                let (prepared, next_root) = prepare_record(
                    &mut directory.fs,
                    segment_root.as_ref(),
                    &mut state,
                    frame,
                    held,
                    limits,
                    FrameKeys { key, stored: true },
                )?;
                state.publish(prepared)?;
                segment_root = next_root;
                Ok(())
            },
            |bytes| verified_hash.update(bytes),
        )?
    };
    let cut = header
        .checked_add(scan.valid_bytes)
        .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "WAL size exhausted"))?;
    if !scan.incomplete_tail.is_empty() {
        validate_tail_payload(
            &mut directory.fs,
            segment_root.as_ref(),
            &scan.incomplete_tail,
            &mut state,
            FrameContext {
                next_commit: scan
                    .last_commit
                    .checked_add(1)
                    .ok_or_else(|| Error::new("CORRUPT_JOURNAL", "tail follows terminal commit"))?,
                ..context
            },
            limits,
            key,
        )?;
    }
    if let Some(status) = &directory.restore_status {
        super::restoration::validate_state(
            status,
            &state,
            &checkpoint_summary,
            segment_root.as_ref(),
            limits,
            scan.incomplete_tail.capacity() as u64,
        )?;
    }
    if let MetadataRecord::ManifestV5(reconciled) = directory.metadata.manifest.manifest_contents()
        && state.commit() < reconciled.authority.restored_commit.get()
    {
        return Err(super::restoration::corrupt());
    }
    Ok(InspectedHistory {
        segment_root,
        checkpoint_segments,
        state,
        checkpoint_summary,
        checkpoint_work,
        scan,
        wal_cut: cut,
        verified_hash,
    })
}

pub(super) struct SealedSegmentRoots {
    pub(super) start: segments::SegmentRoot,
    pub(super) end: segments::SegmentRoot,
}

pub(super) fn verify_sealed_segments<F: StorageFs>(
    directory: &mut OwnedDirectory<F>,
    limits: &Limits,
    key: Option<&crate::privacy::WorkspaceKey>,
) -> Result<Option<SealedSegmentRoots>> {
    let Some(sealed) = directory.metadata.sealed_previous().cloned() else {
        return Ok(None);
    };
    let instance = directory.instance_id().clone();
    let checkpoint = &sealed.generation.checkpoint;
    let cut = checkpoint.commit.get();
    let checkpoint_file = checkpoint.storage_file(sealed.generation.wal.generation.get())?;
    let root = if checkpoint_file == StorageFile::Checkpoint(0) {
        super::directory::verify_file(
            &mut directory.fs,
            StorageFile::Checkpoint(0),
            &checkpoint.sha256,
        )?;
        segments::SegmentRoot::empty(instance.clone())
    } else {
        let mut file = directory.fs.open_readonly(checkpoint_file)?;
        if key.is_some() {
            let ((_, _, _, root), stored) =
                read_store_checkpoint(&mut file, directory, cut, limits.clone(), key)?;
            if stored.sha256 != checkpoint.sha256 {
                return Err(super::authority::corrupt());
            }
            root.ok_or_else(super::authority::corrupt)?
        } else {
            crate::checkpoint::read_segment_index(
                &mut file,
                &instance,
                cut,
                &checkpoint.sha256,
                limits,
            )
            .map_err(resource_error)?
        }
    };
    let end = verify_segment_generation(directory, root.clone(), &sealed, limits, key)?;
    Ok(Some(SealedSegmentRoots { start: root, end }))
}

pub(super) fn verify_segment_generation<F: StorageFs>(
    directory: &mut OwnedDirectory<F>,
    mut root: segments::SegmentRoot,
    sealed: &SealedGenerationReference,
    limits: &Limits,
    key: Option<&crate::privacy::WorkspaceKey>,
) -> Result<segments::SegmentRoot> {
    let instance = directory.instance_id().clone();
    let generation = &sealed.generation.wal;
    let mut segment_limits = segments::SegmentLimits::default().with_key(key);
    segment_limits.max_working_bytes = segment_limits
        .max_working_bytes
        .min(limits.max_staged_bytes / 2);
    if !root.matches_frame(
        instance_bytes(&instance),
        sealed.generation.checkpoint.commit.get(),
    ) {
        return Err(super::authority::corrupt());
    }
    root.verify(&mut directory.fs, segment_limits)
        .map_err(resource_error)?;
    let generation_id = generation.generation.get();
    let path = StorageFile::Wal(generation_id);
    let (header, offset) = super::directory::read_record(
        &mut directory.fs,
        path,
        MetadataKind::WalHeader,
        limits.max_staged_bytes,
    )?;
    let header_bytes = encode_metadata(&header)?;
    if header.instance_id() != &instance
        || super::authority::hash(&header_bytes) != generation.header_sha256
    {
        return Err(super::authority::corrupt());
    }
    let context = FrameContext {
        instance: instance_bytes(&instance),
        generation: generation_id,
        next_commit: generation.first_commit.get(),
    };
    let mut wal = directory.fs.open_readonly(path)?;
    wal.seek(SeekFrom::Start(offset)).map_err(|_| io_error())?;
    let mut hash = Sha256::new();
    hash.update(header_bytes);
    let scan = scan_journal_limited_observed(
        &mut wal,
        context,
        limits.max_staged_bytes,
        |frame| {
            let mut retained = frame.payload.capacity() as u64;
            let opened = decode_protected_frame(frame, &mut retained, limits, key)?;
            let frame = opened.as_ref().unwrap_or(frame);
            let workspace = limits.max_staged_bytes.saturating_sub(retained);
            let mut reader_limits = segment_limits;
            reader_limits.max_working_bytes = reader_limits.max_working_bytes.min(workspace / 2);
            let (_, next) = segments::recover_commit(
                frame,
                &root,
                &mut directory.fs,
                reader_limits,
                segments::RootLimits::with_bytes(limits.max_live_segment_bytes),
                workspace.saturating_add(frame.payload.capacity() as u64),
            )
            .map_err(resource_error)?;
            root = next;
            Ok(())
        },
        |bytes| hash.update(bytes),
    )?;
    if !scan.incomplete_tail.is_empty()
        || scan.valid_bytes.checked_add(offset) != Some(sealed.wal_seal.bytes.get())
        || scan.last_commit != sealed.wal_seal.end_commit.get()
        || format!("{:x}", hash.finalize()) != sealed.wal_seal.sha256
    {
        return Err(super::authority::corrupt());
    }
    Ok(root)
}

type CheckpointContents = (
    DurableState,
    crate::checkpoint::CheckpointSummary,
    crate::database::ReconstructionWork,
    Option<segments::SegmentRoot>,
);

pub(super) fn read_store_checkpoint<F: StorageFs>(
    reader: &mut F::ReadFile,
    directory: &mut OwnedDirectory<F>,
    cut: u64,
    mut limits: Limits,
    key: Option<&crate::privacy::WorkspaceKey>,
) -> Result<(CheckpointContents, crate::privacy::FileDigest)> {
    let instance = directory.instance_id().clone();
    if key.is_some() {
        limits.max_staged_bytes = limits
            .max_staged_bytes
            .checked_sub(crate::privacy::CHECKPOINT_WORKSPACE)
            .ok_or_else(|| {
                resource_error(Error::new(
                    "MEMORY_LIMIT",
                    "encrypted checkpoint decode exceeds staging estimate",
                ))
            })?;
    }
    let cold = matches!(directory.metadata.identity.versions().0, 2 | 4);
    let mut segments = segments::SegmentLimits::default().with_key(key);
    if cold {
        segments.max_working_bytes = segments.max_working_bytes.min(limits.max_staged_bytes / 2);
        limits.max_staged_bytes -= segments.max_working_bytes;
    }
    let visit_rows: &mut crate::checkpoint::ReadSegmentRows<'_> =
        &mut |root, table, schema, version, emit| {
            root.visit_base_rows(&mut directory.fs, table, schema, version, segments, emit)
        };
    if let Some(key) = key {
        let mut plaintext = key.checkpoint_reader(reader, instance_bytes(&instance), cut)?;
        let decoded = crate::checkpoint::read_checkpoint_with_root(
            &mut plaintext,
            &instance,
            cut,
            limits,
            cold.then_some(visit_rows),
        )?;
        let digest = plaintext.finish().map_err(crate::privacy::file_error)?;
        return Ok((decoded, digest));
    }
    let decoded = crate::checkpoint::read_checkpoint_with_root(
        reader,
        &instance,
        cut,
        limits,
        cold.then_some(visit_rows),
    )?;
    let digest = crate::privacy::FileDigest {
        bytes: decoded.1.bytes,
        sha256: decoded.1.file_sha256.clone(),
    };
    Ok((decoded, digest))
}
