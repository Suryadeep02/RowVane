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
enum CheckpointMode<'a> {
    Seal(WalSeal),
    Replace {
        key: Option<&'a crate::privacy::WorkspaceKey>,
        root: Option<&'a segments::SegmentRoot>,
        retiring: Vec<SealedGenerationReference>,
    },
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
pub enum CheckpointTrigger {
    Manual,
    Automatic,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckpointVerification {
    Digest,
    Reconstructed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointCandidateProfile {
    /// Absent when the coordinator verified an existing candidate file.
    pub write_nanos: Option<u64>,
    pub verify_nanos: u64,
    pub verification: CheckpointVerification,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CheckpointPhases {
    pub prepare_nanos: u64,
    pub pending_retirement_nanos: Option<u64>,
    pub retained_verify_nanos: Option<u64>,
    pub candidate: Option<CheckpointCandidateProfile>,
    pub publish_nanos: Option<u64>,
    pub retire_nanos: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointProfile {
    pub cut: u64,
    pub generation: u64,
    pub trigger: CheckpointTrigger,
    pub already_current: bool,
    /// Time inside the storage coordinator. Any unclassified work is included.
    pub elapsed_nanos: u64,
    pub phases: CheckpointPhases,
}

struct PublishedCheckpoint {
    generation: u64,
    candidate: CheckpointCandidateProfile,
    publish_nanos: u64,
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
    pub fn rotate_key(
        &mut self,
        key: std::sync::Arc<crate::privacy::WorkspaceKey>,
    ) -> CheckpointOutcome {
        let MetadataRecord::Identity(identity) = &self.directory.metadata.identity else {
            return CheckpointOutcome::Rejected(super::authority::corrupt());
        };
        let Some(proof) = &identity.key_proof else {
            return CheckpointOutcome::Rejected(Error::new(
                "ENCRYPTION_MODE_MISMATCH",
                "key rotation requires encrypted storage",
            ));
        };
        if let Err(error) = key.validate_proof(
            super::recover::instance_bytes(&identity.instance_id),
            self.segment_root.is_some(),
            proof,
        ) {
            return CheckpointOutcome::Rejected(error);
        }
        if self
            .options
            .workspace_key
            .as_ref()
            .is_some_and(|active| active.id() == key.id())
        {
            return CheckpointOutcome::Rejected(Error::new(
                "KEY_ALREADY_CURRENT",
                "select a new storage data key",
            ));
        }
        self.replace_history(Some(key))
    }

    fn replace_history(
        &mut self,
        key: Option<std::sync::Arc<crate::privacy::WorkspaceKey>>,
    ) -> CheckpointOutcome {
        if self.restore_status.is_some() {
            return CheckpointOutcome::Rejected(super::restoration::required());
        }
        if self.faulted {
            return CheckpointOutcome::Rejected(Error::new(
                "WRITER_FAULTED",
                "recover before rewriting retained history",
            ));
        }
        let started = Instant::now();
        let budget = CheckpointBudget {
            max_staged_bytes: self.options.limits.max_staged_bytes.saturating_sub(8192),
        };
        self.faulted = true;
        match self.publish_replacement_history(key, budget, started) {
            Ok(report) => {
                self.faulted = false;
                CheckpointOutcome::Completed(report)
            }
            Err(CheckpointPublishError::ReadbackLimit) => {
                self.faulted = false;
                CheckpointOutcome::Rejected(Error::new(
                    "CHECKPOINT_RECOVERY_LIMIT",
                    "replacement checkpoint exceeds the recovery budget",
                ))
            }
            Err(CheckpointPublishError::Unknown(error)) => CheckpointOutcome::Unknown(error),
        }
    }

    fn publish_replacement_history(
        &mut self,
        key: Option<std::sync::Arc<crate::privacy::WorkspaceKey>>,
        budget: CheckpointBudget,
        started: Instant,
    ) -> std::result::Result<CheckpointReport, CheckpointPublishError> {
        let already_retired = self.finish_pending_retirement(budget)?;
        let (seal, _) = self.verify_retained_generation(budget)?;
        let current = self.directory.metadata.current();
        let cut = self.state.commit();
        let mut retirement = Vec::new();
        if let Some(sealed) = self.directory.metadata.sealed_previous().cloned() {
            self.verify_retirement_candidate(
                &sealed,
                current.checkpoint.commit.get(),
                budget.max_staged_bytes,
                false,
            )?;
            retirement.push(sealed);
        } else if self.directory.metadata.previous().is_some() {
            return Err(Error::new(
                "UNSEALED_HISTORY",
                "legacy recovery history has no retirement proof",
            )
            .into());
        }
        let retiring = SealedGenerationReference {
            generation: current,
            wal_seal: seal,
        };
        self.verify_retirement_candidate(&retiring, cut, budget.max_staged_bytes, false)?;
        retirement.push(retiring);
        let root = if let Some(active) = &self.segment_root {
            Some(active.rewrite_live(
                &mut self.directory.fs,
                self.options.workspace_key.as_deref(),
                key.as_deref(),
                &self.options,
                budget.max_staged_bytes,
            )?)
        } else {
            None
        };
        let summary = write_checkpoint_with_root(
            &mut std::io::sink(),
            self.directory.instance_id(),
            &self.state,
            root.as_ref(),
            budget,
        )?;
        let reserve = self
            .options
            .checkpoint_disk_reserve(self.stored_checkpoint_bytes(summary.bytes));
        if self.directory.fs.available_space()? < reserve {
            return Err(super::maintenance::capacity().into());
        }
        let published = self.publish_checkpoint(
            &summary,
            budget,
            CheckpointMode::Replace {
                key: key.as_deref(),
                root: root.as_ref(),
                retiring: retirement,
            },
        )?;
        self.options.workspace_key = key;
        self.checkpoint_summary = Some(summary.clone());
        self.checkpoint_segments.clone_from(&root);
        self.segment_root = root;
        self.checkpoint_observe(CheckpointPoint::WriterSwitched);
        let mut report = report(&summary, published.generation, started, false);
        report.bytes = self.directory.checkpoint_bytes;
        report.retired_files = already_retired + self.finish_pending_retirement(budget)?;
        report.retired_files +=
            self.remove_unreachable_segments(cut, None, budget.max_staged_bytes)?;
        report.pause_nanos = started.elapsed().as_nanos();
        Ok(report)
    }

    pub fn compact_history(&mut self) -> CheckpointOutcome {
        if self
            .segment_root
            .as_ref()
            .is_some_and(|root| !root.references().is_empty())
        {
            return self.replace_history(self.options.workspace_key.clone());
        }
        let started = Instant::now();
        let mut report = match self.checkpoint_measured(0, None) {
            CheckpointOutcome::Completed(report) => report,
            outcome => return outcome,
        };
        self.faulted = true;
        match self.retire_verified_history() {
            Ok(retired) => {
                self.faulted = false;
                report.retired_files += retired;
                report.pause_nanos = started.elapsed().as_nanos();
                CheckpointOutcome::Completed(report)
            }
            Err(error) => CheckpointOutcome::Unknown(error),
        }
    }

    fn retire_verified_history(&mut self) -> Result<usize> {
        let budget = self.options.limits.max_staged_bytes.saturating_sub(8192);
        self.verify_retained_generation(CheckpointBudget {
            max_staged_bytes: budget,
        })?;
        let current = self.directory.metadata.current();
        let cut = current.checkpoint.commit.get();
        if cut != self.state.commit() {
            return Err(super::authority::corrupt());
        }
        let mut retired = 0;
        if let Some(sealed) = self.directory.metadata.sealed_previous().cloned() {
            self.verify_retirement_candidate(&sealed, cut, budget, false)?;
            let MetadataRecord::ManifestV3(base) = self.directory.metadata.manifest.base_manifest()
            else {
                return Err(super::authority::corrupt());
            };
            let manifest = self.manifest_for_checkpoint(
                MetadataRecord::ManifestV3(SealedCheckpointManifest {
                    previous: None,
                    retiring: vec![sealed],
                    ..base.clone()
                }),
                self.options.workspace_key.as_deref(),
            )?;
            let authority = DirectoryAuthority {
                manifest,
                ..self.directory.metadata.clone()
            };
            authority.validate()?;
            self.replace_checkpoint_manifest(
                &authority.manifest,
                current.wal.generation.get(),
                budget,
            )?;
            self.directory.metadata = authority;
            retired += self.finish_pending_retirement(CheckpointBudget {
                max_staged_bytes: budget,
            })?;
        } else if self.directory.metadata.previous().is_some() {
            return Err(Error::new(
                "UNSEALED_HISTORY",
                "legacy recovery history has no retirement proof",
            ));
        }
        retired += self.remove_unreachable_segments(cut, None, budget)?;
        Ok(retired)
    }

    fn finish_pending_retirement(&mut self, budget: CheckpointBudget) -> Result<usize> {
        let MetadataRecord::ManifestV3(base) = self.directory.metadata.manifest.base_manifest()
        else {
            return Ok(0);
        };
        if base.retiring.is_empty() {
            return Ok(0);
        }
        let base = base.clone();
        self.verify_retained_generation(budget)?;
        let mut files = Vec::with_capacity(base.retiring.len());
        for sealed in &base.retiring {
            files.push(self.verify_retirement_candidate(
                sealed,
                sealed.wal_seal.end_commit.get(),
                budget.max_staged_bytes,
                true,
            )?);
        }
        let mut retired = 0;
        for files in files {
            retired += self.unlink_retired_generation(files)?;
        }
        let generation = base.wal.generation.get();
        let manifest = self.manifest_for_checkpoint(
            MetadataRecord::ManifestV3(SealedCheckpointManifest {
                retiring: Vec::new(),
                ..base
            }),
            self.options.workspace_key.as_deref(),
        )?;
        let authority = DirectoryAuthority {
            manifest,
            ..self.directory.metadata.clone()
        };
        authority.validate()?;
        self.replace_checkpoint_manifest(&authority.manifest, generation, budget.max_staged_bytes)?;
        self.directory.metadata = authority;
        Ok(retired)
    }

    pub fn checkpoint(&mut self) -> CheckpointOutcome {
        self.checkpoint_measured(0, Some(CheckpointTrigger::Manual))
    }
    pub(super) fn checkpoint_reserved(&mut self, reserved: u64) -> CheckpointOutcome {
        self.checkpoint_measured(reserved, Some(CheckpointTrigger::Automatic))
    }

    pub fn last_checkpoint_profile(&self) -> Option<&CheckpointProfile> {
        self.last_checkpoint_profile.as_ref()
    }

    fn checkpoint_measured(
        &mut self,
        reserved: u64,
        trigger: Option<CheckpointTrigger>,
    ) -> CheckpointOutcome {
        let started = Instant::now();
        let mut phases = CheckpointPhases::default();
        let mut outcome = self.run_checkpoint(reserved, started, &mut phases);
        if let CheckpointOutcome::Completed(report) = &mut outcome {
            report.pause_nanos = started.elapsed().as_nanos();
            if let Some(trigger) = trigger {
                self.last_checkpoint_profile = Some(CheckpointProfile {
                    cut: report.cut,
                    generation: report.generation,
                    trigger,
                    already_current: report.already_current,
                    elapsed_nanos: u64::try_from(report.pause_nanos).unwrap_or(u64::MAX),
                    phases,
                });
            }
        }
        outcome
    }

    fn run_checkpoint(
        &mut self,
        reserved: u64,
        started: Instant,
        phases: &mut CheckpointPhases,
    ) -> CheckpointOutcome {
        if self.restore_status.is_some() {
            return CheckpointOutcome::Rejected(super::restoration::required());
        }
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
        self.faulted = true;
        let pending_retirement = matches!(self.directory.metadata.manifest.base_manifest(),
            MetadataRecord::ManifestV3(base) if !base.retiring.is_empty());
        let pending_started = Instant::now();
        let carried_retirement = match self.finish_pending_retirement(budget) {
            Ok(retired) => retired,
            Err(error) => return CheckpointOutcome::Unknown(error),
        };
        phases.pending_retirement_nanos =
            pending_retirement.then(|| elapsed_nanos(pending_started));
        self.faulted = false;
        let preparing = Instant::now();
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
            phases.prepare_nanos = elapsed_nanos(preparing);
            let mut report = report(&summary, current.wal.generation.get(), started, true);
            report.bytes = self.directory.checkpoint_bytes;
            report.retired_files = carried_retirement;
            if self.segment_root.is_some() && self.directory.metadata.previous().is_some() {
                self.faulted = true;
                let verifying = Instant::now();
                match self
                    .verify_retained_generation(budget)
                    .and_then(|(_, start)| {
                        phases.retained_verify_nanos = Some(elapsed_nanos(verifying));
                        let retiring = Instant::now();
                        let retired = self.retire_segments(
                            &start.ok_or_else(super::authority::corrupt)?,
                            budget.max_staged_bytes,
                        )?;
                        phases.retire_nanos = Some(elapsed_nanos(retiring));
                        Ok(retired)
                    }) {
                    Ok(retired) => report.retired_files += retired,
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
        phases.prepare_nanos = elapsed_nanos(preparing);
        self.faulted = true;
        self.checkpoint_observe(CheckpointPoint::Frozen);
        let verifying = Instant::now();
        let seal = match self.verify_retained_generation(budget) {
            Ok((seal, _)) => seal,
            Err(error) => return CheckpointOutcome::Unknown(error),
        };
        phases.retained_verify_nanos = Some(elapsed_nanos(verifying));
        let reserve = self
            .options
            .checkpoint_disk_reserve(self.stored_checkpoint_bytes(summary.bytes));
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
        match self.publish_checkpoint(&summary, budget, CheckpointMode::Seal(seal)) {
            Ok(published) => {
                phases.candidate = Some(published.candidate);
                phases.publish_nanos = Some(published.publish_nanos);
                self.checkpoint_summary = Some(summary.clone());
                let sealed_segments =
                    std::mem::replace(&mut self.checkpoint_segments, self.segment_root.clone());
                self.checkpoint_observe(CheckpointPoint::WriterSwitched);
                let retires = retire.is_some() || sealed_segments.is_some();
                let retiring = Instant::now();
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
                phases.retire_nanos = retires.then(|| elapsed_nanos(retiring));
                self.faulted = false;
                let mut report = report(&summary, published.generation, started, false);
                report.bytes = self.directory.checkpoint_bytes;
                report.retired_files = carried_retirement + retired_files;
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
        mode: CheckpointMode<'_>,
    ) -> std::result::Result<PublishedCheckpoint, CheckpointPublishError> {
        let current = self.directory.metadata.current();
        let cut = self.state.commit();
        let exhausted = cut == u64::MAX;
        let first = cut.saturating_add(1);
        let replacement = matches!(mode, CheckpointMode::Replace { .. });
        let generation = self
            .next_checkpoint_generation(current.wal.generation.get(), replacement.then_some(cut))?;
        let ordinary_key = self.options.workspace_key.clone();
        let ordinary_root = self.segment_root.clone();
        let (key, root, previous, retiring, final_path) = match mode {
            CheckpointMode::Seal(wal_seal) => (
                ordinary_key.as_deref(),
                ordinary_root.as_ref(),
                Some(SealedGenerationReference {
                    generation: current,
                    wal_seal,
                }),
                Vec::new(),
                StorageFile::Checkpoint(cut),
            ),
            CheckpointMode::Replace {
                key,
                root,
                retiring,
            } => (
                key,
                root,
                None,
                retiring,
                StorageFile::CheckpointGeneration { cut, generation },
            ),
        };
        let (stored, candidate, publishing) = if self.directory.fs.file_exists(final_path)? {
            if replacement {
                return Err(super::authority::corrupt().into());
            }
            let verifying = Instant::now();
            let (verified, verification) =
                self.verify_checkpoint_candidate(final_path, summary, budget, key, root)?;
            let verify_nanos = elapsed_nanos(verifying);
            self.checkpoint_observe(CheckpointPoint::CheckpointVerified);
            let publishing = Instant::now();
            self.directory.fs.sync_existing(final_path)?;
            self.checkpoint_observe(CheckpointPoint::CheckpointSynchronized);
            (
                verified,
                CheckpointCandidateProfile {
                    write_nanos: None,
                    verify_nanos,
                    verification,
                },
                publishing,
            )
        } else {
            let writing = Instant::now();
            let temp = available_slot(&mut self.directory.fs, |slot| {
                StorageFile::CheckpointAttempt { cut, slot }
            })?;
            let mut file = self.directory.fs.create_file(temp)?;
            let (written, disk_digest) = if let Some(key) = key {
                let remaining = budget
                    .max_staged_bytes
                    .checked_sub(crate::privacy::CHECKPOINT_WORKSPACE)
                    .ok_or(CheckpointPublishError::ReadbackLimit)?;
                let mut output = key.checkpoint_writer(
                    &mut file,
                    super::recover::instance_bytes(self.directory.instance_id()),
                    cut,
                )?;
                let summary = write_checkpoint_with_root(
                    &mut output,
                    self.directory.instance_id(),
                    &self.state,
                    root,
                    CheckpointBudget {
                        max_staged_bytes: remaining,
                    },
                )?;
                let digest = output.finish().map_err(crate::privacy::file_error)?;
                (summary, digest)
            } else {
                let summary = write_checkpoint_with_root(
                    &mut file,
                    self.directory.instance_id(),
                    &self.state,
                    root,
                    budget,
                )?;
                let digest = crate::privacy::FileDigest {
                    bytes: summary.bytes,
                    sha256: summary.file_sha256.clone(),
                };
                (summary, digest)
            };
            if written != *summary {
                return Err(super::authority::corrupt().into());
            }
            let write_nanos = elapsed_nanos(writing);
            self.checkpoint_observe(CheckpointPoint::CheckpointWritten);
            let verifying = Instant::now();
            let (verified, verification) =
                match self.verify_checkpoint_candidate(temp, summary, budget, key, root) {
                    Ok(digest) => digest,
                    Err(error) => {
                        if matches!(error, CheckpointPublishError::ReadbackLimit) {
                            drop(file);
                            self.directory.fs.remove_file(temp)?;
                        }
                        return Err(error);
                    }
                };
            if verified != disk_digest {
                return Err(super::authority::corrupt().into());
            }
            let verify_nanos = elapsed_nanos(verifying);
            self.checkpoint_observe(CheckpointPoint::CheckpointVerified);
            let publishing = Instant::now();
            file.sync_all().map_err(|_| io_error())?;
            self.checkpoint_observe(CheckpointPoint::CheckpointSynchronized);
            drop(file);
            self.directory.fs.rename(temp, final_path)?;
            self.checkpoint_observe(CheckpointPoint::CheckpointRenamed);
            (
                verified,
                CheckpointCandidateProfile {
                    write_nanos: Some(write_nanos),
                    verify_nanos,
                    verification,
                },
                publishing,
            )
        };
        self.directory.fs.sync_dir(StorageDir::Checkpoints)?;
        self.checkpoint_observe(CheckpointPoint::CheckpointsSynchronized);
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
                sha256: stored.sha256,
            },
            wal: WalReference {
                file: StorageFile::Wal(generation).name(),
                generation: DecimalU64::new(generation),
                first_commit: DecimalU64::new(first),
                header_sha256: super::authority::hash(&encode_metadata(&wal_header)?),
            },
            previous,
            retiring,
            exhausted,
        });
        let manifest = self.manifest_for_checkpoint(manifest, key)?;
        let authority = DirectoryAuthority {
            identity: self.directory.metadata.identity.clone(),
            manifest,
            wal_header,
        };
        authority.validate()?;
        self.replace_checkpoint_manifest(&authority.manifest, generation, budget.max_staged_bytes)?;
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
        self.directory.checkpoint_bytes = stored.bytes;
        self.published_wal_bytes = writer.position();
        self.writer = writer;
        Ok(PublishedCheckpoint {
            generation,
            candidate,
            publish_nanos: elapsed_nanos(publishing),
        })
    }

    fn next_checkpoint_generation(
        &mut self,
        mut generation: u64,
        replacement_cut: Option<u64>,
    ) -> Result<u64> {
        for _ in 0..1024 {
            generation = generation
                .checked_add(1)
                .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "WAL generation exhausted"))?;
            if self
                .directory
                .fs
                .file_exists(StorageFile::Wal(generation))?
            {
                continue;
            }
            if let Some(cut) = replacement_cut
                && self
                    .directory
                    .fs
                    .file_exists(StorageFile::CheckpointGeneration { cut, generation })?
            {
                continue;
            }
            return Ok(generation);
        }
        Err(slots_exhausted())
    }

    fn manifest_for_checkpoint(
        &self,
        manifest: MetadataRecord,
        key: Option<&crate::privacy::WorkspaceKey>,
    ) -> Result<MetadataRecord> {
        let manifest = match self.directory.metadata.manifest.manifest_contents() {
            MetadataRecord::ManifestV5(existing) => {
                MetadataRecord::ManifestV5(ReconciledManifest {
                    source_manifest: Box::new(manifest),
                    ..existing.clone()
                })
            }
            _ => manifest,
        };
        super::authority::authenticate_manifest(manifest, key)
    }

    fn replace_checkpoint_manifest(
        &mut self,
        manifest: &MetadataRecord,
        generation: u64,
        budget: u64,
    ) -> Result<()> {
        crate::canonical::metrics::serialized(
            manifest,
            super::metadata_codec::MAX_METADATA_PAYLOAD,
            budget,
        )?;
        let temp = available_slot(&mut self.directory.fs, |slot| {
            StorageFile::ManifestAttempt { generation, slot }
        })?;
        super::directory::write_record(&mut self.directory.fs, temp, manifest)?;
        self.checkpoint_observe(CheckpointPoint::ManifestSynchronized);
        self.directory.fs.rename(temp, StorageFile::Manifest)?;
        self.checkpoint_observe(CheckpointPoint::ManifestReplaced);
        self.directory.fs.sync_dir(StorageDir::Root)?;
        self.checkpoint_observe(CheckpointPoint::RootSynchronized);
        Ok(())
    }
    fn verify_checkpoint_candidate(
        &mut self,
        path: StorageFile,
        expected: &CheckpointSummary,
        budget: CheckpointBudget,
        key: Option<&crate::privacy::WorkspaceKey>,
        expected_root: Option<&segments::SegmentRoot>,
    ) -> std::result::Result<
        (crate::privacy::FileDigest, CheckpointVerification),
        CheckpointPublishError,
    > {
        let source = self.state.checkpoint_source();
        if key.is_none()
            && expected_root.is_none()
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
            return Ok((
                crate::privacy::FileDigest {
                    bytes,
                    sha256: expected.file_sha256.clone(),
                },
                CheckpointVerification::Digest,
            ));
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
        let ((state, observed, _, root), stored) = super::inspect::read_store_checkpoint(
            &mut file,
            &mut self.directory,
            expected.cut,
            limits,
            key,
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
        if root.as_ref().map(segments::SegmentRoot::references)
            != expected_root.map(segments::SegmentRoot::references)
            || state.database().uses_cold_rows() != self.state.database().uses_cold_rows()
        {
            return Err(super::authority::corrupt().into());
        }
        Ok((stored, CheckpointVerification::Reconstructed))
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
            current
                .checkpoint
                .storage_file(current.wal.generation.get())?,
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
            if let Some(previous) = super::inspect::verify_sealed_segments(
                &mut self.directory,
                &limits,
                self.options.workspace_key.as_deref(),
            )? {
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
                self.options.workspace_key.as_deref(),
            )?;
            if observed.references() != active.references() {
                return Err(super::authority::corrupt());
            }
        }
        Ok((seal, retained_start))
    }
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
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
