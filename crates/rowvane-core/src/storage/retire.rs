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
        let current = self
            .segment_root
            .as_ref()
            .ok_or_else(super::authority::corrupt)?;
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
                    if commit <= previous.cut && !previous.contains(commit, ordinal)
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
        let SealedGenerationReference {
            generation: old,
            wal_seal,
        } = sealed;
        if wal_seal.end_commit.get() != end_commit {
            return Err(super::authority::corrupt());
        }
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
        let checkpoint = StorageFile::Checkpoint(old.checkpoint.commit.get());
        let wal = StorageFile::Wal(old.wal.generation.get());
        let limit = usize::try_from(budget / 1024)
            .unwrap_or(usize::MAX)
            .min(4096);
        for role in [checkpoint, wal] {
            let inventory = self.directory.fs.inventory(role.directory(), limit)?;
            if !inventory
                .iter()
                .any(|entry| entry.file == Some(role) && entry.kind == StorageEntryKind::File)
            {
                return Err(Error::new(
                    "MISSING_REFERENCED_FILE",
                    "retirement candidate is missing or not an ordinary typed file; preserve history",
                ));
            }
        }
        // The old manifest bound this exact checkpoint. Validate before either
        // unlink; a corrupt or unknown generation remains diagnostic evidence.
        super::directory::verify_file(&mut self.directory.fs, checkpoint, &old.checkpoint.sha256)?;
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
        self.checkpoint_observe(CheckpointPoint::RetirementVerified);
        self.directory.fs.remove_file(checkpoint)?;
        self.checkpoint_observe(CheckpointPoint::RetiredCheckpoint);
        self.directory.fs.remove_file(wal)?;
        self.checkpoint_observe(CheckpointPoint::RetiredWal);
        self.directory.fs.sync_dir(StorageDir::Checkpoints)?;
        self.directory.fs.sync_dir(StorageDir::Wal)?;
        self.checkpoint_observe(CheckpointPoint::RetirementSynchronized);
        Ok(2)
    }
}
