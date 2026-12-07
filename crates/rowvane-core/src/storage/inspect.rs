//! Locked stopped-source inspection. This path never obtains a WAL write handle.
use super::recover::{empty_state, instance_bytes, resource_error, validate_tail_payload};
use super::*;
use crate::{
    Error, Result,
    durable::{DurableState, Id, ProducerStatus, decode_transition_limited},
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
            crate::checkpoint::measure_checkpoint(
                directory.instance_id(),
                &state,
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
            report,
            limits,
        })
    }
    pub fn report(&self) -> &ColdSourceReport {
        &self.report
    }
    pub fn base_snapshot(&self) -> Vec<crate::database::BaseSnapshot> {
        self.state.database().base_snapshot()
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
        (
            empty_state(limits)?,
            crate::checkpoint::CheckpointSummary {
                cut: 0,
                bytes: directory.checkpoint_bytes,
                records: 0,
                rows: 0,
                logical_sha256: empty_digest(b"rowvane-logical-state-v1\0"),
                derived_sha256: empty_digest(b"rowvane-derived-state-v1\0"),
                file_sha256: manifest.checkpoint.sha256.clone(),
            },
        )
    } else {
        let mut file = directory
            .fs
            .open_readonly(StorageFile::Checkpoint(manifest.checkpoint.commit.get()))?;
        let (state, summary, work) = crate::checkpoint::read_checkpoint_with_work(
            &mut file,
            directory.instance_id(),
            manifest.checkpoint.commit.get(),
            limits.clone(),
        )?;
        if summary.file_sha256 != manifest.checkpoint.sha256 {
            return Err(super::authority::corrupt());
        }
        checkpoint_work = work;
        (state, summary)
    };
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
                let available = limits.max_staged_bytes.saturating_sub(held);
                let sizing = crate::canonical::metrics::input(&frame.payload, available)
                    .map_err(resource_error)?;
                let transition =
                    decode_transition_limited(frame, available).map_err(resource_error)?;
                state.apply_replay_reserved(
                    &transition,
                    frame.commit,
                    held.saturating_add(sizing.working_bytes()),
                )
            },
            |bytes| verified_hash.update(bytes),
        )?
    };
    let cut = header
        .checked_add(scan.valid_bytes)
        .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "WAL size exhausted"))?;
    if !scan.incomplete_tail.is_empty() {
        validate_tail_payload(
            &scan.incomplete_tail,
            &mut state,
            FrameContext {
                next_commit: scan
                    .last_commit
                    .checked_add(1)
                    .ok_or_else(|| Error::new("CORRUPT_JOURNAL", "tail follows terminal commit"))?,
                ..context
            },
            limits.max_staged_bytes,
        )?;
    }
    if let Some(status) = &directory.restore_status {
        super::restoration::validate_state(
            status,
            &state,
            &checkpoint_summary,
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
        state,
        checkpoint_summary,
        checkpoint_work,
        scan,
        wal_cut: cut,
        verified_hash,
    })
}
