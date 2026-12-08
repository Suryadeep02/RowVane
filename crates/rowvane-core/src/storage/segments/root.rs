use super::*;
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(crate) struct RootLimits {
    pub(super) max_segments: usize,
    pub(super) max_bytes: u64,
}

impl Default for RootLimits {
    fn default() -> Self {
        Self {
            max_segments: 256,
            max_bytes: crate::limits::Limits::default().max_live_segment_bytes,
        }
    }
}
impl RootLimits {
    pub(crate) fn with_bytes(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SegmentRoot {
    instance: Id,
    pub(crate) cut: u64,
    references: Arc<Vec<SegmentReference>>,
    bytes: u64,
}

fn invalid() -> Error {
    Error::new(
        "INVALID_SEGMENT_ROOT",
        "segment references disagree with their owning commit or prior root",
    )
}

impl SegmentRoot {
    pub(in crate::storage) fn without_segments(&self) -> Self {
        Self {
            instance: self.instance.clone(),
            cut: self.cut,
            references: Arc::default(),
            bytes: 0,
        }
    }
    pub(in crate::storage) fn empty(instance: Id) -> Self {
        Self {
            instance,
            cut: 0,
            references: Arc::default(),
            bytes: 0,
        }
    }

    pub(in crate::storage) fn references(&self) -> &[SegmentReference] {
        &self.references
    }
    pub(in crate::storage) fn contains(&self, commit: u64, ordinal: u32) -> bool {
        self.references
            .binary_search_by_key(&(commit, ordinal), |reference| reference.identity.version())
            .is_ok()
    }
    pub(super) fn live_bytes(&self) -> u64 {
        self.bytes
    }

    pub(super) fn prepare_next_slot(
        &self,
        fs: &mut impl StorageFs,
        identity: &SegmentIdentity,
    ) -> Result<()> {
        if self.instance != identity.instance || self.cut.checked_add(1) != Some(identity.commit) {
            return Err(invalid());
        }
        // A verified owner has resolved the complete WAL prefix to this cut.
        // A final segment for its next commit has no published reference yet.
        let path = StorageFile::Segment {
            commit: identity.commit,
            ordinal: identity.ordinal,
        };
        if fs.file_exists(path)? {
            fs.remove_file(path)?;
        }
        Ok(())
    }

    pub(super) fn from_checkpoint(
        instance: Id,
        cut: u64,
        references: Vec<SegmentReference>,
        limits: RootLimits,
    ) -> Result<Self> {
        if references.len() > limits.max_segments.min(256) {
            return Err(size_limit());
        }
        if references
            .windows(2)
            .any(|pair| pair[0].identity.version() >= pair[1].identity.version())
        {
            return Err(invalid());
        }
        let mut bytes = 0_u64;
        for (index, reference) in references.iter().enumerate() {
            if reference.identity.instance != instance
                || reference.identity.commit == 0
                || reference.identity.commit > cut
            {
                return Err(invalid());
            }
            if references[..index]
                .iter()
                .filter(|prior| prior.identity.same_domain(&reference.identity))
                .count()
                >= MAX_MERGE_SOURCES
            {
                return Err(size_limit());
            }
            bytes = bytes
                .checked_add(reference.bytes)
                .filter(|sum| *sum <= limits.max_bytes)
                .ok_or_else(size_limit)?;
        }
        Ok(Self {
            instance,
            cut,
            references: Arc::new(references),
            bytes,
        })
    }

    pub(crate) fn matches_frame(&self, instance: [u8; 16], cut: u64) -> bool {
        cut == self.cut && instance == super::super::recover::instance_bytes(&self.instance)
    }

    pub(super) fn instance(&self) -> &Id {
        &self.instance
    }

    pub(super) fn digest(&self) -> Result<String> {
        let mut hash = Sha256::new();
        hash.update(b"rowvane-segment-root-v1\0");
        hash.update(super::super::recover::instance_bytes(&self.instance));
        hash.update(self.cut.to_le_bytes());
        for reference in &*self.references {
            hash.update(super::codec::header(&reference.identity)?);
            hash.update(reference.entries.to_le_bytes());
            hash.update(reference.bytes.to_le_bytes());
            hash.update(reference.sha256);
        }
        Ok(format!("{:x}", hash.finalize()))
    }

    pub(super) fn advance(
        &self,
        cut: u64,
        replaced: &[(u64, u32)],
        added: impl IntoIterator<Item = SegmentReference>,
        limits: RootLimits,
    ) -> Result<Self> {
        if self.cut.checked_add(1) != Some(cut)
            || replaced.windows(2).any(|pair| pair[0] >= pair[1])
            || replaced.iter().any(|key| {
                self.references
                    .binary_search_by_key(key, |reference| reference.identity.version())
                    .is_err()
            })
        {
            return Err(invalid());
        }
        let mut added = added.into_iter().peekable();
        let limit = limits.max_segments.min(256);
        if replaced.is_empty() && added.peek().is_none() {
            if self.references.len() > limit || self.bytes > limits.max_bytes {
                return Err(size_limit());
            }
            return Ok(Self {
                instance: self.instance.clone(),
                cut,
                references: self.references.clone(),
                bytes: self.bytes,
            });
        }
        let mut references: Vec<_> = self
            .references
            .iter()
            .filter(|reference| {
                replaced
                    .binary_search(&reference.identity.version())
                    .is_err()
            })
            .cloned()
            .collect();
        // A rewritten file has a new commit position. Replacing an older
        // subset could promote obsolete rows ahead of still-retained inputs.
        for key in replaced {
            let index = self
                .references
                .binary_search_by_key(key, |reference| reference.identity.version())
                .expect("checked replacement identity");
            let previous = &self.references[index].identity;
            if references
                .iter()
                .any(|current| current.identity.same_domain(previous))
            {
                return Err(invalid());
            }
        }
        let mut bytes = references
            .iter()
            .try_fold(0_u64, |sum, reference| sum.checked_add(reference.bytes))
            .ok_or_else(size_limit)?;
        if references.len() > limit || bytes > limits.max_bytes {
            return Err(size_limit());
        }
        for reference in added {
            if reference.identity.commit != cut
                || reference.identity.instance != self.instance
                || references
                    .last()
                    .is_some_and(|prior| prior.identity.version() >= reference.identity.version())
            {
                return Err(invalid());
            }
            bytes = bytes
                .checked_add(reference.bytes)
                .filter(|sum| *sum <= limits.max_bytes)
                .ok_or_else(size_limit)?;
            if references.len() == limit
                || references
                    .iter()
                    .filter(|current| current.identity.same_domain(&reference.identity))
                    .count()
                    == MAX_MERGE_SOURCES
            {
                return Err(size_limit());
            }
            references.push(reference);
        }
        Ok(Self {
            instance: self.instance.clone(),
            cut,
            references: Arc::new(references),
            bytes,
        })
    }

    pub(in crate::storage) fn verify(
        &self,
        fs: &mut impl StorageFs,
        limits: SegmentLimits,
    ) -> Result<()> {
        for reference in &*self.references {
            verify_reference(fs, reference, limits)?;
        }
        Ok(())
    }

    pub(super) fn read_domain<F: StorageFs>(
        &self,
        fs: &mut F,
        domain: &SegmentIdentity,
        limits: SegmentLimits,
        mut emit: impl FnMut(SegmentEntry) -> Result<()>,
    ) -> Result<()> {
        for entry in self.merged_domain(fs, domain, limits)? {
            emit(entry?)?;
        }
        Ok(())
    }

    pub(super) fn merged_domain<F: StorageFs>(
        &self,
        fs: &mut F,
        domain: &SegmentIdentity,
        mut limits: SegmentLimits<'_>,
    ) -> Result<SegmentMerge<SegmentInput<F::ReadFile>>> {
        if domain.instance != self.instance {
            return Err(invalid());
        }
        let references = self
            .references
            .iter()
            .filter(|reference| reference.identity.same_domain(domain));
        let mut readers = Vec::new();
        let original_limits = limits;
        limits.reserve_crypto_workspace(references.clone().count())?;
        for reference in references {
            if readers.len() >= limits.max_merge_sources.min(MAX_MERGE_SOURCES) {
                return Err(size_limit());
            }
            readers.push(open_reference(fs, reference, original_limits)?);
        }
        SegmentMerge::open(readers, true, limits)
    }

    #[cfg(test)]
    pub(super) fn compact_domain<F: StorageFs>(
        &self,
        fs: &mut F,
        replacement: SegmentIdentity,
        mut limits: SegmentLimits,
        root_limits: RootLimits,
    ) -> Result<Self> {
        if self.cut.checked_add(1) != Some(replacement.commit) {
            return Err(invalid());
        }
        let replaced: Vec<_> = self
            .references
            .iter()
            .filter(|reference| reference.identity.same_domain(&replacement))
            .map(|reference| reference.identity.version())
            .collect();
        limits.max_working_bytes /= 2;
        let mut entries = self.merged_domain(fs, &replacement, limits)?.peekable();
        let cut = replacement.commit;
        if entries.peek().is_none() {
            return self.advance(cut, &replaced, [], root_limits);
        }
        self.prepare_next_slot(fs, &replacement)?;
        let reference = stage_segment(fs, replacement, entries, limits)?;
        self.advance(cut, &replaced, [reference], root_limits)
    }
}

pub(super) fn verify_reference(
    fs: &mut impl StorageFs,
    reference: &SegmentReference,
    limits: SegmentLimits,
) -> Result<()> {
    let mut reader = open_reference(fs, reference, limits)?;
    while reader.next_entry()?.is_some() {}
    Ok(())
}

pub(super) fn open_reference<F: StorageFs>(
    fs: &mut F,
    reference: &SegmentReference,
    limits: SegmentLimits,
) -> Result<SegmentReader<SegmentInput<F::ReadFile>>> {
    let file = StorageFile::Segment {
        commit: reference.identity.commit,
        ordinal: reference.identity.ordinal,
    };
    open_segment(fs.open_readonly(file)?, reference.clone(), limits)
}
