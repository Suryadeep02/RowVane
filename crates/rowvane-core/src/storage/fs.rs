use crate::{Result, journal::JournalIo};
use std::ffi::{OsStr, OsString};
use std::io::{self, Read, Seek};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageEntryKind {
    File,
    Directory,
    Symlink,
    Other,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageEntry {
    pub name: OsString,
    pub kind: StorageEntryKind,
    pub file: Option<StorageFile>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum StorageDir {
    Root,
    Checkpoints,
    Wal,
    Staging,
    Diagnostics,
    Segments,
}
impl StorageDir {
    pub fn relative(self) -> &'static str {
        match self {
            Self::Root => "",
            Self::Checkpoints => "checkpoints",
            Self::Wal => "wal",
            Self::Staging => "staging",
            Self::Diagnostics => "diagnostics",
            Self::Segments => "segments",
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum StorageFile {
    Lock,
    RestoreRequired,
    Identity,
    IdentityTemp,
    Manifest,
    ManifestTemp,
    Checkpoint(u64),
    CheckpointGeneration {
        cut: u64,
        generation: u64,
    },
    CheckpointTemp(u64),
    CheckpointAttempt {
        cut: u64,
        slot: u64,
    },
    ManifestAttempt {
        generation: u64,
        slot: u64,
    },
    Wal(u64),
    TailQuarantine {
        generation: u64,
        cut: u64,
        slot: u64,
    },
    Segment {
        commit: u64,
        ordinal: u32,
    },
    SegmentAttempt {
        commit: u64,
        ordinal: u32,
    },
}
impl StorageFile {
    pub fn recognize(directory: StorageDir, name: &OsStr) -> Option<Self> {
        let name = name.to_str()?;
        fn numbers(name: &str, prefix: &str, suffix: &str, count: usize) -> Option<Vec<u64>> {
            let text = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
            if text.len() != count * 20 + count - 1 {
                return None;
            }
            text.split('-')
                .map(|part| {
                    if part.len() == 20 && part.bytes().all(|b| b.is_ascii_digit()) {
                        part.parse().ok()
                    } else {
                        None
                    }
                })
                .collect()
        }
        let candidate = match (directory, name) {
            (StorageDir::Root, "LOCK") => Self::Lock,
            (StorageDir::Root, "RESTORE_REQUIRED") => Self::RestoreRequired,
            (StorageDir::Root, "IDENTITY") => Self::Identity,
            (StorageDir::Root, "IDENTITY.tmp") => Self::IdentityTemp,
            (StorageDir::Root, "MANIFEST") => Self::Manifest,
            (StorageDir::Root, "MANIFEST.tmp") => Self::ManifestTemp,
            (StorageDir::Root, _) => {
                let n = numbers(name, "manifest-", ".tmp", 2)?;
                Self::ManifestAttempt {
                    generation: n[0],
                    slot: n[1],
                }
            }
            (StorageDir::Checkpoints, _) => {
                if let Some(n) = numbers(name, "checkpoint-", ".bin", 1) {
                    Self::Checkpoint(n[0])
                } else if let Some(n) = numbers(name, "checkpoint-", ".bin", 2) {
                    Self::CheckpointGeneration {
                        cut: n[0],
                        generation: n[1],
                    }
                } else if let Some(n) = numbers(name, "checkpoint-", ".tmp", 1) {
                    Self::CheckpointTemp(n[0])
                } else {
                    let n = numbers(name, "checkpoint-", ".tmp", 2)?;
                    Self::CheckpointAttempt {
                        cut: n[0],
                        slot: n[1],
                    }
                }
            }
            (StorageDir::Wal, _) => Self::Wal(numbers(name, "wal-", ".log", 1)?[0]),
            (StorageDir::Diagnostics, _) => {
                let n = numbers(name, "tail-", ".bin", 3)?;
                Self::TailQuarantine {
                    generation: n[0],
                    cut: n[1],
                    slot: n[2],
                }
            }
            (StorageDir::Segments, _) => {
                if let Some(n) = numbers(name, "state-", ".seg", 2) {
                    Self::Segment {
                        commit: n[0],
                        ordinal: n[1].try_into().ok()?,
                    }
                } else {
                    let n = numbers(name, "state-", ".tmp", 2)?;
                    Self::SegmentAttempt {
                        commit: n[0],
                        ordinal: n[1].try_into().ok()?,
                    }
                }
            }
            _ => return None,
        };
        (candidate.name() == name).then_some(candidate)
    }
    pub fn directory(self) -> StorageDir {
        match self {
            Self::Checkpoint(_)
            | Self::CheckpointGeneration { .. }
            | Self::CheckpointTemp(_)
            | Self::CheckpointAttempt { .. } => StorageDir::Checkpoints,
            Self::Wal(_) => StorageDir::Wal,
            Self::TailQuarantine { .. } => StorageDir::Diagnostics,
            Self::Segment { .. } | Self::SegmentAttempt { .. } => StorageDir::Segments,
            _ => StorageDir::Root,
        }
    }
    pub fn name(self) -> String {
        match self {
            Self::Lock => "LOCK".into(),
            Self::RestoreRequired => "RESTORE_REQUIRED".into(),
            Self::Identity => "IDENTITY".into(),
            Self::IdentityTemp => "IDENTITY.tmp".into(),
            Self::Manifest => "MANIFEST".into(),
            Self::ManifestTemp => "MANIFEST.tmp".into(),
            Self::Checkpoint(n) => super::metadata_validate::checkpoint_file(n),
            Self::CheckpointGeneration { cut, generation } => {
                format!("checkpoint-{cut:020}-{generation:020}.bin")
            }
            Self::CheckpointTemp(n) => format!("checkpoint-{n:020}.tmp"),
            Self::CheckpointAttempt { cut, slot } => format!("checkpoint-{cut:020}-{slot:020}.tmp"),
            Self::ManifestAttempt { generation, slot } => {
                format!("manifest-{generation:020}-{slot:020}.tmp")
            }
            Self::Wal(n) => super::metadata_validate::wal_file(n),
            Self::TailQuarantine {
                generation,
                cut,
                slot,
            } => format!("tail-{generation:020}-{cut:020}-{slot:020}.bin"),
            Self::Segment { commit, ordinal } => format!("state-{commit:020}-{ordinal:020}.seg"),
            Self::SegmentAttempt { commit, ordinal } => {
                format!("state-{commit:020}-{ordinal:020}.tmp")
            }
        }
    }
    pub fn relative(self) -> String {
        let dir = self.directory().relative();
        if dir.is_empty() {
            self.name()
        } else {
            format!("{dir}/{}", self.name())
        }
    }
}
pub trait DirectoryLock {
    fn synchronize(&mut self) -> io::Result<()>;
}
/// Filesystem boundary shared by native I/O and deterministic crash models.
/// Every returned file must retain this adapter's read/write/sync behavior.
pub trait StorageFs {
    type File: JournalIo;
    type ReadFile: Read + Seek;
    type Lock: DirectoryLock;
    fn available_space(&self) -> Result<u64>;
    fn root_empty(&self) -> Result<bool>;
    fn prepare_root(&mut self) -> Result<()>;
    fn sync_parent(&mut self) -> Result<()>;
    fn create_dir(&mut self, directory: StorageDir) -> Result<()>;
    fn sync_dir(&mut self, directory: StorageDir) -> Result<()>;
    fn directory_exists(&self, directory: StorageDir) -> Result<bool>;
    fn file_exists(&self, file: StorageFile) -> Result<bool>;
    fn create_lock(&mut self) -> Result<Self::Lock>;
    fn lock_existing(&mut self) -> Result<Self::Lock>;
    /// Acquire without modifying/synchronizing the lock file. Native adapters
    /// use a read-only descriptor; legacy custom adapters retain their guard.
    fn lock_existing_readonly(&mut self) -> Result<Self::Lock> {
        self.lock_existing()
    }
    fn create_file(&mut self, file: StorageFile) -> Result<Self::File>;
    fn open_file(&mut self, file: StorageFile) -> Result<Self::File>;
    fn open_readonly(&mut self, file: StorageFile) -> Result<Self::ReadFile>;
    fn sync_existing(&mut self, file: StorageFile) -> Result<()>;
    fn inventory(&mut self, directory: StorageDir, limit: usize) -> Result<Vec<StorageEntry>>;
    fn remove_file(&mut self, file: StorageFile) -> Result<()>;
    fn rename(&mut self, from: StorageFile, to: StorageFile) -> Result<()>;
}
