use super::*;
use crate::{Error, Result};

pub(super) fn remove_segments(
    fs: &mut impl StorageFs,
    budget: u64,
    mut obsolete: impl FnMut(StorageFile) -> bool,
) -> Result<usize> {
    let limit = usize::try_from(budget / 512)
        .unwrap_or(usize::MAX)
        .min(65_536);
    let mut removed = 0;
    for entry in fs.inventory(StorageDir::Segments, limit)? {
        if entry.kind == StorageEntryKind::File
            && let Some(file) = entry.file
            && obsolete(file)
        {
            fs.remove_file(file)?;
            removed += 1;
        }
    }
    if removed != 0 {
        fs.sync_dir(StorageDir::Segments)?;
    }
    Ok(removed)
}

impl<F: StorageFs> EngineStore<F> {
    pub(super) fn retire_segments(
        &mut self,
        previous: &segments::SegmentRoot,
        budget: u64,
    ) -> Result<usize> {
        if self
            .directory
            .metadata
            .previous()
            .is_none_or(|sealed| sealed.checkpoint.commit.get() != previous.cut)
        {
            return Err(super::authority::corrupt());
        }
        // Files referenced after the sealed checkpoint must have been
        // introduced by a retained WAL frame or inherited from its root.
        self.remove_unreachable_segments(previous.cut, Some(previous), budget)
    }

    pub(super) fn remove_unreachable_segments(
        &mut self,
        cut: u64,
        previous: Option<&segments::SegmentRoot>,
        budget: u64,
    ) -> Result<usize> {
        let Some(current) = &self.segment_root else {
            return Ok(0);
        };
        self.base_pins.retain(|pin| pin.strong_count() != 0);
        let pinned: Vec<_> = self
            .base_pins
            .iter()
            .filter_map(|pin| pin.upgrade())
            .collect();
        remove_segments(&mut self.directory.fs, budget, |file| {
            matches!(
                file,
                StorageFile::Segment { commit, ordinal }
                    if commit <= cut && !previous.is_some_and(|root| root.contains(commit, ordinal))
                        && !current.contains(commit, ordinal)
                        && !pinned.iter().any(|pin| pin.root.contains(commit, ordinal))
            )
        })
    }

    pub(super) fn retire_generation(
        &mut self,
        sealed: SealedGenerationReference,
        end_commit: u64,
        budget: u64,
    ) -> Result<usize> {
        let old = &sealed.generation;
        let current = self.directory.metadata.current();
        let previous = self
            .directory
            .metadata
            .previous()
            .ok_or_else(super::authority::corrupt)?;
        if old.checkpoint.commit >= previous.checkpoint.commit
            || old.wal.generation >= previous.wal.generation
            || old.checkpoint.commit == current.checkpoint.commit
            || old.wal.generation == current.wal.generation
        {
            return Err(super::authority::corrupt());
        }
        let files = self.verify_retirement_candidate(&sealed, end_commit, budget, false)?;
        self.unlink_retired_generation(files)
    }

    pub(super) fn verify_retirement_candidate(
        &mut self,
        sealed: &SealedGenerationReference,
        end_commit: u64,
        budget: u64,
        may_be_retired: bool,
    ) -> Result<[Option<StorageFile>; 2]> {
        let SealedGenerationReference {
            generation: old,
            wal_seal,
        } = sealed;
        if wal_seal.end_commit.get() != end_commit {
            return Err(super::authority::corrupt());
        }
        let checkpoint = old.checkpoint.storage_file(old.wal.generation.get())?;
        let wal = StorageFile::Wal(old.wal.generation.get());
        let limit = usize::try_from(budget / 1024)
            .unwrap_or(usize::MAX)
            .min(4096);
        let mut remaining = [None; 2];
        for (index, role) in [checkpoint, wal].into_iter().enumerate() {
            let inventory = self.directory.fs.inventory(role.directory(), limit)?;
            match inventory
                .iter()
                .find(|entry| entry.name == role.name().as_str())
            {
                Some(entry) if entry.file == Some(role) && entry.kind == StorageEntryKind::File => {
                    remaining[index] = Some(role)
                }
                None if may_be_retired => continue,
                _ => {
                    return Err(Error::new(
                        "MISSING_REFERENCED_FILE",
                        "retirement candidate is missing or not an ordinary typed file; preserve history",
                    ));
                }
            }
        }
        // The old manifest bound this exact checkpoint. Validate before either
        // unlink; a corrupt or unknown generation remains diagnostic evidence.
        if remaining[0].is_some() {
            super::directory::verify_file(
                &mut self.directory.fs,
                checkpoint,
                &old.checkpoint.sha256,
            )?;
        }
        if remaining[1].is_some() {
            self.verify_retired_wal(wal, old, wal_seal, budget)?;
        }
        self.checkpoint_observe(CheckpointPoint::RetirementVerified);
        Ok(remaining)
    }

    fn verify_retired_wal(
        &mut self,
        wal: StorageFile,
        old: &GenerationReference,
        wal_seal: &WalSeal,
        budget: u64,
    ) -> Result<()> {
        let (header, _) = super::directory::read_record(
            &mut self.directory.fs,
            wal,
            MetadataKind::WalHeader,
            budget,
        )?;
        let MetadataRecord::WalHeader(ref metadata) = header else {
            unreachable!()
        };
        if metadata.instance_id != *self.directory.instance_id()
            || metadata.generation != old.wal.generation
            || metadata.first_commit != old.wal.first_commit
            || super::authority::hash(&encode_metadata(&header)?) != old.wal.header_sha256
        {
            return Err(super::authority::corrupt());
        }
        let observed =
            super::directory::verify_file(&mut self.directory.fs, wal, &wal_seal.sha256)?;
        if observed != wal_seal.bytes.get() {
            return Err(Error::new(
                "CORRUPT_JOURNAL",
                "retired WAL differs from its verified sealed prefix; preserve it",
            ));
        }
        Ok(())
    }

    pub(super) fn unlink_retired_generation(
        &mut self,
        [checkpoint, wal]: [Option<StorageFile>; 2],
    ) -> Result<usize> {
        if let Some(checkpoint) = checkpoint {
            self.directory.fs.remove_file(checkpoint)?;
            self.checkpoint_observe(CheckpointPoint::RetiredCheckpoint);
        }
        if let Some(wal) = wal {
            self.directory.fs.remove_file(wal)?;
            self.checkpoint_observe(CheckpointPoint::RetiredWal);
        }
        self.directory.fs.sync_dir(StorageDir::Checkpoints)?;
        self.directory.fs.sync_dir(StorageDir::Wal)?;
        self.checkpoint_observe(CheckpointPoint::RetirementSynchronized);
        Ok(usize::from(checkpoint.is_some()) + usize::from(wal.is_some()))
    }
}
