//! Locked stopped-source inspection. This path never obtains a WAL write handle.
use super::recover::{
    empty_state, instance_bytes, prepare_record, resource_error, validate_tail_payload,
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
pub struct ColdSource<F: StorageFs = NativeFs> {
    // The lock remains owned through the last source read (including backup).
    directory: OwnedDirectory<F>,
    state: DurableState,
    segment_root: Option<segments::SegmentRoot>,
    report: ColdSourceReport,
    #[cfg_attr(not(unix), allow(dead_code))]
    limits: Limits,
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
    #[cfg(unix)]
    pub fn source_path(&self) -> &Path {
        self.directory.fs.root_path()
    }
}
impl<F: StorageFs> ColdSource<F> {
    #[cfg(unix)]
    pub(super) fn into_backup_parts(self) -> (OwnedDirectory<F>, ColdSourceReport, Limits) {
        drop(self.state);
        (self.directory, self.report, self.limits)
    }
    pub fn open_with_fs(fs: F, limits: Limits) -> Result<Self> {
        let mut directory = OwnedDirectory::open_readonly_with_budget(fs, limits.max_staged_bytes)?;
        let InspectedHistory {
            segment_root,
            state,
            checkpoint_summary,
            scan,
            wal_cut,
            ..
        } = inspect_history(&mut directory, &limits)?;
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
        })
    }
    pub fn report(&self) -> &ColdSourceReport {
        &self.report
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
                let mut limits = segments::SegmentLimits::default();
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
        match &self.directory.metadata.manifest {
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
) -> Result<InspectedHistory> {
    let manifest = directory.metadata().current();
    let segmented = directory.metadata().identity.versions().0 == 2;
    let sealed_segments = if segmented {
        verify_sealed_segments(directory, limits)?
    } else {
        None
    };
    let mut segment_root = if segmented && manifest.checkpoint.commit.get() == 0 {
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
    let (mut state, checkpoint_summary) = if manifest.checkpoint.commit.get() == 0 {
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
        let mut file = directory
            .fs
            .open_readonly(StorageFile::Checkpoint(manifest.checkpoint.commit.get()))?;
        let (state, summary, work, root) = read_store_checkpoint(
            &mut file,
            directory,
            manifest.checkpoint.commit.get(),
            limits.clone(),
        )?;
        if summary.file_sha256 != manifest.checkpoint.sha256 {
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
    if let MetadataRecord::ManifestV5(reconciled) = &directory.metadata.manifest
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
) -> Result<Option<SealedSegmentRoots>> {
    let Some(sealed) = directory.metadata.sealed_previous().cloned() else {
        return Ok(None);
    };
    let instance = directory.instance_id().clone();
    let checkpoint = &sealed.generation.checkpoint;
    let cut = checkpoint.commit.get();
    let root = if cut == 0 {
        super::directory::verify_file(
            &mut directory.fs,
            StorageFile::Checkpoint(0),
            &checkpoint.sha256,
        )?;
        segments::SegmentRoot::empty(instance.clone())
    } else {
        let mut file = directory.fs.open_readonly(StorageFile::Checkpoint(cut))?;
        crate::checkpoint::read_segment_index(&mut file, &instance, cut, &checkpoint.sha256, limits)
            .map_err(resource_error)?
    };
    let end = verify_segment_generation(directory, root.clone(), &sealed, limits)?;
    Ok(Some(SealedSegmentRoots { start: root, end }))
}

pub(super) fn verify_segment_generation<F: StorageFs>(
    directory: &mut OwnedDirectory<F>,
    mut root: segments::SegmentRoot,
    sealed: &SealedGenerationReference,
    limits: &Limits,
) -> Result<segments::SegmentRoot> {
    let instance = directory.instance_id().clone();
    let generation = &sealed.generation.wal;
    let mut segment_limits = segments::SegmentLimits::default();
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
            let workspace = limits
                .max_staged_bytes
                .saturating_sub(frame.payload.capacity() as u64);
            let mut reader_limits = segment_limits;
            reader_limits.max_working_bytes = reader_limits.max_working_bytes.min(workspace / 2);
            let (_, next) = segments::recover_commit(
                frame,
                &root,
                &mut directory.fs,
                reader_limits,
                segments::RootLimits::with_bytes(limits.max_live_segment_bytes),
                workspace,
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

pub(super) fn read_store_checkpoint<F: StorageFs>(
    reader: &mut F::ReadFile,
    directory: &mut OwnedDirectory<F>,
    cut: u64,
    mut limits: Limits,
) -> Result<(
    DurableState,
    crate::checkpoint::CheckpointSummary,
    crate::database::ReconstructionWork,
    Option<segments::SegmentRoot>,
)> {
    let instance = directory.instance_id().clone();
    let cold = directory.metadata.identity.versions().0 == 2;
    let mut segments = segments::SegmentLimits::default();
    if cold {
        segments.max_working_bytes = segments.max_working_bytes.min(limits.max_staged_bytes / 2);
        limits.max_staged_bytes -= segments.max_working_bytes;
    }
    let visit_rows: &mut crate::checkpoint::ReadSegmentRows<'_> =
        &mut |root, table, schema, version, emit| {
            root.visit_base_rows(&mut directory.fs, table, schema, version, segments, emit)
        };
    crate::checkpoint::read_checkpoint_with_root(
        reader,
        &instance,
        cut,
        limits,
        cold.then_some(visit_rows),
    )
}
