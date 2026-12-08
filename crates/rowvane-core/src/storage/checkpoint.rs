use super::*;
use crate::{
    Error, Result,
    checkpoint::{CheckpointBudget, CheckpointSummary, write_checkpoint_with_root},
    durable::{DecimalU64, DurableState},
    journal::{FrameContext, JournalIo, JournalWriter},
};
use std::time::Instant;
#[derive(Debug)]
pub enum CheckpointOutcome {
    Rejected(Error),
    Completed(CheckpointReport),
    Unknown(Error),
}
enum CheckpointPublishError {
    ReadbackLimit,
    Unknown(Error),
}
impl From<Error> for CheckpointPublishError {
    fn from(error: Error) -> Self {
        Self::Unknown(error)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointReport {
    pub cut: u64,
    pub generation: u64,
    pub bytes: u64,
    pub logical_sha256: String,
    pub derived_sha256: String,
    pub pause_nanos: u128,
    pub retired_files: usize,
    pub already_current: bool,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckpointPoint {
    Frozen,
    CheckpointWritten,
    CheckpointVerified,
    CheckpointSynchronized,
    CheckpointRenamed,
    CheckpointsSynchronized,
    WalSynchronized,
    WalDirectorySynchronized,
    ManifestSynchronized,
    ManifestReplaced,
    RootSynchronized,
    WriterSwitched,
    RetirementVerified,
    RetiredCheckpoint,
    RetiredWal,
    RetirementSynchronized,
}
impl<F: StorageFs> EngineStore<F> {
    pub fn checkpoint(&mut self) -> CheckpointOutcome {
        self.checkpoint_reserved(0)
    }
    pub(super) fn checkpoint_reserved(&mut self, reserved: u64) -> CheckpointOutcome {
        if self.restore_status.is_some() {
            return CheckpointOutcome::Rejected(super::restoration::required());
        }
        let started = Instant::now();
        if self.faulted {
            return CheckpointOutcome::Rejected(Error::new(
                "WRITER_FAULTED",
                "recovery is required before checkpointing",
            ));
        }
        let current = self.directory.metadata.current();
        let budget = CheckpointBudget {
            max_staged_bytes: self
                .options
                .limits
                .max_staged_bytes
                .saturating_sub(reserved)
                .saturating_sub(8192),
        };
        let summary = match self
            .checkpoint_summary
            .as_ref()
            .filter(|summary| summary.cut == self.state.commit())
            .cloned()
            .map(Ok)
            .unwrap_or_else(|| {
                write_checkpoint_with_root(
                    &mut std::io::sink(),
                    self.directory.instance_id(),
                    &self.state,
                    self.segment_root.as_ref(),
                    budget,
                )
            }) {
            Ok(summary) => summary,
            Err(error) => return CheckpointOutcome::Rejected(error),
        };
        if current.checkpoint.commit.get() == self.state.commit() {
            let mut report = report(&summary, current.wal.generation.get(), started, true);
            if self.segment_root.is_some() && self.directory.metadata.previous().is_some() {
                self.faulted = true;
                match self
                    .verify_retained_generation(budget)
                    .and_then(|(_, start)| {
                        self.retire_segments(
                            &start.ok_or_else(super::authority::corrupt)?,
                            budget.max_staged_bytes,
                        )
                    }) {
                    Ok(retired) => report.retired_files = retired,
                    Err(error) => return CheckpointOutcome::Unknown(error),
                }
                self.faulted = false;
            }
            return CheckpointOutcome::Completed(report);
        }
        match self
            .checkpoint_size
            .bytes_with_root(budget.max_staged_bytes, self.segment_root.as_ref())
        {
            Ok(bytes) if bytes == summary.bytes => {}
            Ok(_) => {
                return CheckpointOutcome::Rejected(Error::new(
                    "INVARIANT_VIOLATION",
                    "checkpoint size accounting drift",
                ));
            }
            Err(error) => return CheckpointOutcome::Rejected(error),
        }
        self.faulted = true;
        self.checkpoint_observe(CheckpointPoint::Frozen);
        let seal = match self.verify_retained_generation(budget) {
            Ok((seal, _)) => seal,
            Err(error) => return CheckpointOutcome::Unknown(error),
        };
        let reserve = summary
            .bytes
            .saturating_add(self.options.max_payload_bytes as u64)
            .saturating_add(96)
            .max(self.options.minimum_free_bytes);
        match self.directory.fs.available_space() {
            Err(error) => return CheckpointOutcome::Unknown(error),
            Ok(free) if free < reserve => {
                self.faulted = false;
                return CheckpointOutcome::Rejected(Error::new(
                    "DISK_BUDGET_EXCEEDED",
                    "insufficient advisory capacity for checkpoint and largest frame",
                ));
            }
            Ok(_) => {}
        }
        let retire = self
            .directory
            .metadata
            .sealed_previous()
            .cloned()
            .map(|previous| (previous, current.checkpoint.commit.get()));
        match self.publish_checkpoint(&summary, budget, seal) {
            Ok(generation) => {
                self.checkpoint_summary = Some(summary.clone());
                let sealed_segments =
                    std::mem::replace(&mut self.checkpoint_segments, self.segment_root.clone());
                self.checkpoint_observe(CheckpointPoint::WriterSwitched);
                let mut retired_files = if let Some((previous, end)) = retire {
                    match self.retire_generation(previous, end, budget.max_staged_bytes) {
                        Ok(count) => count,
                        Err(error) => return CheckpointOutcome::Unknown(error),
                    }
                } else {
                    0
                };
                if let Some(sealed) = &sealed_segments {
                    match self.retire_segments(sealed, budget.max_staged_bytes) {
                        Ok(count) => retired_files += count,
                        Err(error) => return CheckpointOutcome::Unknown(error),
                    }
                }
                self.faulted = false;
                let mut report = report(&summary, generation, started, false);
                report.retired_files = retired_files;
                CheckpointOutcome::Completed(report)
            }
            Err(CheckpointPublishError::ReadbackLimit) => {
                self.faulted = false;
                CheckpointOutcome::Rejected(Error::new(
                    "CHECKPOINT_RECOVERY_LIMIT",
                    "new checkpoint cannot be reconstructed within the available budget",
                ))
            }
            Err(CheckpointPublishError::Unknown(error)) => CheckpointOutcome::Unknown(error),
        }
    }
    pub fn set_checkpoint_observer(
        &mut self,
        observer: impl FnMut(CheckpointPoint, &DurableState) + Send + 'static,
    ) {
        self.checkpoint_observer = Some(Box::new(observer));
    }
    pub(super) fn checkpoint_observe(&mut self, point: CheckpointPoint) {
        if let Some(observer) = &mut self.checkpoint_observer {
            observer(point, &self.state);
        }
    }
    fn publish_checkpoint(
        &mut self,
        summary: &CheckpointSummary,
        budget: CheckpointBudget,
        seal: WalSeal,
    ) -> std::result::Result<u64, CheckpointPublishError> {
        let current = self.directory.metadata.current();
        let cut = self.state.commit();
        let exhausted = cut == u64::MAX;
        let first = cut.saturating_add(1);
        let final_path = StorageFile::Checkpoint(cut);
        if self.directory.fs.file_exists(final_path)? {
            self.verify_checkpoint_candidate(final_path, summary, budget)?;
            self.checkpoint_observe(CheckpointPoint::CheckpointVerified);
            self.directory.fs.sync_existing(final_path)?;
            self.checkpoint_observe(CheckpointPoint::CheckpointSynchronized);
        } else {
            let temp = available_slot(&mut self.directory.fs, |slot| {
                StorageFile::CheckpointAttempt { cut, slot }
            })?;
            let mut file = self.directory.fs.create_file(temp)?;
            let written = write_checkpoint_with_root(
                &mut file,
                self.directory.instance_id(),
                &self.state,
                self.segment_root.as_ref(),
                budget,
            )?;
            if written != *summary {
                return Err(super::authority::corrupt().into());
            }
            self.checkpoint_observe(CheckpointPoint::CheckpointWritten);
            if let Err(error) = self.verify_checkpoint_candidate(temp, summary, budget) {
                if matches!(error, CheckpointPublishError::ReadbackLimit) {
                    drop(file);
                    self.directory.fs.remove_file(temp)?;
                }
                return Err(error);
            }
            self.checkpoint_observe(CheckpointPoint::CheckpointVerified);
            file.sync_all().map_err(|_| io_error())?;
            self.checkpoint_observe(CheckpointPoint::CheckpointSynchronized);
            drop(file);
            self.directory.fs.rename(temp, final_path)?;
            self.checkpoint_observe(CheckpointPoint::CheckpointRenamed);
        }
        self.directory.fs.sync_dir(StorageDir::Checkpoints)?;
        self.checkpoint_observe(CheckpointPoint::CheckpointsSynchronized);
        let mut generation = current.wal.generation.get();
        let mut selected = None;
        for _ in 0..1024 {
            generation = generation
                .checked_add(1)
                .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "WAL generation exhausted"))?;
            if !self
                .directory
                .fs
                .file_exists(StorageFile::Wal(generation))?
            {
                selected = Some(generation);
                break;
            }
        }
        let generation = selected.ok_or_else(slots_exhausted)?;
        let wal_header = MetadataRecord::WalHeader(WalHeaderMetadata {
            format_version: DecimalU64::new(1),
            semantic_version: DecimalU64::new(1),
            instance_id: self.directory.instance_id().clone(),
            generation: DecimalU64::new(generation),
            first_commit: DecimalU64::new(first),
        });
        crate::canonical::metrics::serialized(
            &wal_header,
            super::metadata_codec::MAX_METADATA_PAYLOAD,
            budget.max_staged_bytes,
        )?;
        let wal_header_bytes = super::directory::write_record(
            &mut self.directory.fs,
            StorageFile::Wal(generation),
            &wal_header,
        )?;
        self.checkpoint_observe(CheckpointPoint::WalSynchronized);
        self.directory.fs.sync_dir(StorageDir::Wal)?;
        self.checkpoint_observe(CheckpointPoint::WalDirectorySynchronized);
        let manifest = MetadataRecord::ManifestV3(SealedCheckpointManifest {
            format_version: DecimalU64::new(3),
            semantic_version: DecimalU64::new(1),
            instance_id: self.directory.instance_id().clone(),
            checkpoint: CheckpointReference {
                file: final_path.name(),
                commit: DecimalU64::new(cut),
                sha256: summary.file_sha256.clone(),
            },
            wal: WalReference {
                file: StorageFile::Wal(generation).name(),
                generation: DecimalU64::new(generation),
                first_commit: DecimalU64::new(first),
                header_sha256: super::authority::hash(&encode_metadata(&wal_header)?),
            },
            previous: Some(SealedGenerationReference {
                generation: current,
                wal_seal: seal,
            }),
            exhausted,
        });
        let manifest = match &self.directory.metadata.manifest {
            MetadataRecord::ManifestV5(existing) => {
                MetadataRecord::ManifestV5(ReconciledManifest {
                    source_manifest: Box::new(manifest),
                    ..existing.clone()
                })
            }
            _ => manifest,
        };
        let authority = DirectoryAuthority {
            identity: self.directory.metadata.identity.clone(),
            manifest,
            wal_header,
        };
        authority.validate()?;
        crate::canonical::metrics::serialized(
            &authority.manifest,
            super::metadata_codec::MAX_METADATA_PAYLOAD,
            budget.max_staged_bytes,
        )?;
        let temp = available_slot(&mut self.directory.fs, |slot| {
            StorageFile::ManifestAttempt { generation, slot }
        })?;
        super::directory::write_record(&mut self.directory.fs, temp, &authority.manifest)?;
        self.checkpoint_observe(CheckpointPoint::ManifestSynchronized);
        self.directory.fs.rename(temp, StorageFile::Manifest)?;
        self.checkpoint_observe(CheckpointPoint::ManifestReplaced);
        self.directory.fs.sync_dir(StorageDir::Root)?;
        self.checkpoint_observe(CheckpointPoint::RootSynchronized);
        let file = self.directory.fs.open_file(StorageFile::Wal(generation))?;
        let context = FrameContext {
            instance: super::recover::instance_bytes(self.directory.instance_id()),
            generation,
            next_commit: first,
        };
        let mut hash = sha2::Sha256::new();
        use sha2::Digest;
        hash.update(encode_metadata(&authority.wal_header)?);
        let writer = if exhausted {
            JournalWriter::resume_exhausted(file, context, self.options.max_payload_bytes)?
        } else {
            JournalWriter::new(file, context, self.options.max_payload_bytes)?
        }
        .with_verified_prefix(hash, wal_header_bytes)?;
        self.directory.metadata = authority;
        self.directory.wal_header_bytes = wal_header_bytes;
        self.directory.checkpoint_bytes = summary.bytes;
        self.writer = writer;
        Ok(generation)
    }
    fn verify_checkpoint_candidate(
        &mut self,
        path: StorageFile,
        expected: &CheckpointSummary,
        budget: CheckpointBudget,
    ) -> std::result::Result<(), CheckpointPublishError> {
        let source = self.state.checkpoint_source();
        if self.segment_root.is_none()
            && !source.database().has_window_views()
            && !source.has_lifecycle()
            && source.checkpoint_slots().len() == 0
            && !source.has_source_controls()
            && !source.has_rolling_clocks()
            && !source.has_versioned_schemas()
        {
            let bytes =
                super::directory::verify_file(&mut self.directory.fs, path, &expected.file_sha256)?;
            if bytes != expected.bytes {
                return Err(super::authority::corrupt().into());
            }
            return Ok(());
        }
        // The private reconstructed root coexists with the current root and any
        // write waiting on maintenance. Its state and decoder workspace both
        // come from the remaining staging allowance.
        let mut limits = self.options.limits.clone();
        let live = self.state.state_bytes_estimate();
        // Reconstruction also accounts for intermediate aggregate and index
        // state while assembling their final representation.
        let reconstruction_state = live.saturating_add((live / 2).max(4096));
        limits.max_state_bytes = reconstruction_state.min(
            limits
                .max_state_bytes
                .saturating_sub(self.checkpoint_size.estimated_bytes()),
        );
        limits.max_staged_bytes = budget
            .max_staged_bytes
            .checked_sub(limits.max_state_bytes)
            .ok_or(CheckpointPublishError::ReadbackLimit)?;
        let mut file = self.directory.fs.open_readonly(path)?;
        let (state, observed, _, root) = super::inspect::read_store_checkpoint(
            &mut file,
            &mut self.directory,
            expected.cut,
            limits,
        )
        .map_err(|error| {
            if error.code == "RECOVERY_RESOURCE_INCOMPATIBLE" {
                CheckpointPublishError::ReadbackLimit
            } else {
                error.into()
            }
        })?;
        if observed != *expected {
            return Err(super::authority::corrupt().into());
        }
        if root.is_some() != self.segment_root.is_some()
            || state.database().uses_cold_rows() != self.state.database().uses_cold_rows()
        {
            return Err(super::authority::corrupt().into());
        }
        Ok(())
    }
    fn verify_retained_generation(
        &mut self,
        budget: CheckpointBudget,
    ) -> Result<(WalSeal, Option<segments::SegmentRoot>)> {
        let (bytes, end, sha256) = self.writer.verified_prefix().ok_or_else(|| {
            Error::new(
                "CORRUPT_JOURNAL",
                "active writer has no verified prefix proof",
            )
        })?;
        if end != self.state.commit() {
            return Err(super::authority::corrupt());
        }
        for (role, record) in [
            (
                StorageFile::Identity,
                self.directory.metadata.identity.clone(),
            ),
            (
                StorageFile::Manifest,
                self.directory.metadata.manifest.clone(),
            ),
        ] {
            crate::canonical::metrics::serialized(
                &record,
                super::metadata_codec::MAX_METADATA_PAYLOAD,
                budget.max_staged_bytes,
            )?;
            let hash = super::authority::hash(&encode_metadata(&record)?);
            super::directory::verify_file(&mut self.directory.fs, role, &hash)?;
        }
        let current = self.directory.metadata.current();
        super::directory::verify_file(
            &mut self.directory.fs,
            StorageFile::Checkpoint(current.checkpoint.commit.get()),
            &current.checkpoint.sha256,
        )?;
        let observed = super::directory::verify_file(
            &mut self.directory.fs,
            StorageFile::Wal(current.wal.generation.get()),
            &sha256,
        )?;
        if observed != bytes {
            return Err(super::authority::corrupt());
        }
        let seal = WalSeal {
            bytes: DecimalU64::new(bytes),
            end_commit: DecimalU64::new(end),
            sha256,
        };
        let mut retained_start = None;
        if let Some(active) = &self.segment_root {
            let checkpoint = self
                .checkpoint_segments
                .as_ref()
                .ok_or_else(super::authority::corrupt)?;
            let mut limits = self.options.limits.clone();
            limits.max_staged_bytes = budget.max_staged_bytes;
            if let Some(previous) =
                super::inspect::verify_sealed_segments(&mut self.directory, &limits)?
            {
                if previous.end.references() != checkpoint.references() {
                    return Err(super::authority::corrupt());
                }
                retained_start = Some(previous.start);
            }
            let sealed = SealedGenerationReference {
                generation: current,
                wal_seal: seal.clone(),
            };
            let observed = super::inspect::verify_segment_generation(
                &mut self.directory,
                checkpoint.clone(),
                &sealed,
                &limits,
            )?;
            if observed.references() != active.references() {
                return Err(super::authority::corrupt());
            }
        }
        Ok((seal, retained_start))
    }
}
fn report(
    summary: &CheckpointSummary,
    generation: u64,
    started: Instant,
    already_current: bool,
) -> CheckpointReport {
    CheckpointReport {
        cut: summary.cut,
        generation,
        bytes: summary.bytes,
        logical_sha256: summary.logical_sha256.clone(),
        derived_sha256: summary.derived_sha256.clone(),
        pause_nanos: started.elapsed().as_nanos(),
        retired_files: 0,
        already_current,
    }
}
pub(super) fn available_slot<F: StorageFs>(
    fs: &mut F,
    role: impl Fn(u64) -> StorageFile,
) -> Result<StorageFile> {
    for slot in 0..1024 {
        let path = role(slot);
        if !fs.file_exists(path)? {
            return Ok(path);
        }
    }
    Err(slots_exhausted())
}
fn slots_exhausted() -> Error {
    Error::new(
        "CHECKPOINT_RESOURCE_LIMIT",
        "checkpoint attempt slots exhausted; preserve partial evidence for diagnosis",
    )
}
fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "checkpoint synchronization failed; reopen before further writes",
    )
}
