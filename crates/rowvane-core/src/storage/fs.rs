use crate::{Result, journal::JournalIo};
use std::io::{self, Read, Seek};
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum StorageDir {
    Root,
    Checkpoints,
    Wal,
    Staging,
    Diagnostics,
}
impl StorageDir {
    pub fn relative(self) -> &'static str {
        match self {
            Self::Root => "",
            Self::Checkpoints => "checkpoints",
            Self::Wal => "wal",
            Self::Staging => "staging",
            Self::Diagnostics => "diagnostics",
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum StorageFile {
    Lock,
    Identity,
    IdentityTemp,
    Manifest,
    ManifestTemp,
    Checkpoint(u64),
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
}
impl StorageFile {
    pub fn directory(self) -> StorageDir {
        match self {
            Self::Checkpoint(_) | Self::CheckpointTemp(_) | Self::CheckpointAttempt { .. } => {
                StorageDir::Checkpoints
            }
            Self::Wal(_) => StorageDir::Wal,
            Self::TailQuarantine { .. } => StorageDir::Diagnostics,
            _ => StorageDir::Root,
        }
    }
    pub fn name(self) -> String {
        match self {
            Self::Lock => "LOCK".into(),
            Self::Identity => "IDENTITY".into(),
            Self::IdentityTemp => "IDENTITY.tmp".into(),
            Self::Manifest => "MANIFEST".into(),
            Self::ManifestTemp => "MANIFEST.tmp".into(),
            Self::Checkpoint(n) => super::metadata_validate::checkpoint_file(n),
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
    fn create_file(&mut self, file: StorageFile) -> Result<Self::File>;
    fn open_file(&mut self, file: StorageFile) -> Result<Self::File>;
    fn open_readonly(&mut self, file: StorageFile) -> Result<Self::ReadFile>;
    fn sync_existing(&mut self, file: StorageFile) -> Result<()>;
    fn rename(&mut self, from: StorageFile, to: StorageFile) -> Result<()>;
}
