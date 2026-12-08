mod base;
mod checkpoint;
mod codec;
mod commit;
mod merge;
mod pin;
mod root;
use crate::{Error, Result, Row, Value, durable::Id};
use serde::{Deserialize, Serialize};

use crate::{
    journal::JournalIo,
    storage::{StorageDir, StorageFile, StorageFs},
};
#[cfg(test)]
use codec::write_segment;
use codec::{SegmentReader, write_segment_chunk};
pub(super) use commit::{bind_commit, recover_commit};
use merge::SegmentMerge;
#[cfg(test)]
use merge::merge_segments;
pub use pin::BaseReadPin;
pub(super) use pin::PinnedBase;
pub(crate) use root::{RootLimits, SegmentRoot};

const MAX_MERGE_SOURCES: usize = 16;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct SegmentIdentity {
    instance: Id,
    relation: Id,
    schema_version: u64,
    key_column: Option<u16>,
    pub(super) commit: u64,
    ordinal: u32,
}

impl SegmentIdentity {
    fn same_domain(&self, other: &Self) -> bool {
        self.instance == other.instance
            && self.relation == other.relation
            && self.schema_version == other.schema_version
            && self.key_column == other.key_column
    }

    fn version(&self) -> (u64, u32) {
        (self.commit, self.ordinal)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct SegmentReference {
    pub(super) identity: SegmentIdentity,
    entries: u64,
    bytes: u64,
    sha256: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SegmentEntry {
    key: Vec<Value>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    row: Option<Row>,
}

impl SegmentEntry {
    fn estimated_bytes(&self) -> u64 {
        crate::memory::row(&self.key)
            .saturating_add(self.row.as_ref().map_or(0, crate::memory::row))
    }

    fn validate(&self, identity: &SegmentIdentity) -> Result<()> {
        if self.key.len() != 1 + usize::from(identity.key_column.is_some())
            || self.key.iter().any(Value::is_null)
            || self.row.as_ref().is_some_and(Vec::is_empty)
        {
            return Err(Error::new(
                "INVALID_SEGMENT_ENTRY",
                "invalid typed segment key or row",
            ));
        }
        for value in self.key.iter().chain(self.row.iter().flatten()) {
            value.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct SegmentLimits {
    max_bytes: u64,
    max_record_bytes: usize,
    pub(super) max_working_bytes: u64,
    pub(super) max_staged_disk_bytes: u64,
    max_merge_sources: usize,
}

impl Default for SegmentLimits {
    fn default() -> Self {
        Self {
            max_bytes: 32 * 1_048_576,
            max_record_bytes: 1_048_576,
            max_working_bytes: 64 * 1_048_576,
            max_staged_disk_bytes: u64::MAX,
            max_merge_sources: MAX_MERGE_SOURCES,
        }
    }
}

fn size_limit() -> Error {
    Error::new(
        "SEGMENT_LIMIT",
        "segment bytes or buffers exceed configured limits",
    )
}

fn memory_limit() -> Error {
    Error::new(
        "MEMORY_LIMIT",
        "state segment buffers exceed the staged byte estimate",
    )
}

fn corrupt() -> Error {
    Error::new(
        "CORRUPT_SEGMENT",
        "segment identity, order or integrity check failed",
    )
}

#[cfg(test)]
fn stage_segment(
    fs: &mut impl StorageFs,
    identity: SegmentIdentity,
    entries: impl IntoIterator<Item = Result<SegmentEntry>>,
    limits: SegmentLimits,
) -> Result<SegmentReference> {
    stage_segment_chunk(
        fs,
        identity,
        &mut entries.into_iter().peekable(),
        limits,
        false,
    )
}

fn stage_segment_chunk(
    fs: &mut impl StorageFs,
    identity: SegmentIdentity,
    entries: &mut std::iter::Peekable<impl Iterator<Item = Result<SegmentEntry>>>,
    limits: SegmentLimits,
    split: bool,
) -> Result<SegmentReference> {
    let temporary = StorageFile::SegmentAttempt {
        commit: identity.commit,
        ordinal: identity.ordinal,
    };
    let final_file = StorageFile::Segment {
        commit: identity.commit,
        ordinal: identity.ordinal,
    };
    if fs.file_exists(final_file)? {
        return Err(Error::new(
            "STORAGE_ALREADY_EXISTS",
            "immutable state segment already exists",
        ));
    }
    // Only the coordinator can stage this identity, and roots only name .seg files.
    if fs.file_exists(temporary)? {
        fs.remove_file(temporary)?;
    }
    let mut file = fs.create_file(temporary)?;
    let reference = write_segment_chunk(&mut file, identity, entries, limits, split)?;
    file.sync_all()
        .map_err(|_| Error::new("STORAGE_IO", "state segment synchronization failed"))?;
    drop(file);
    let mut readback =
        SegmentReader::open(fs.open_readonly(temporary)?, reference.clone(), limits)?;
    while readback.next_entry()?.is_some() {}
    drop(readback);
    fs.rename(temporary, final_file)?;
    fs.sync_dir(StorageDir::Segments)?;
    Ok(reference)
}

#[cfg(test)]
mod tests;
