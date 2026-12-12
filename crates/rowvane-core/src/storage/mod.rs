mod authority;
mod checkpoint;
mod coordinator;
mod directory;
#[cfg(test)]
mod encrypted_tests;
mod fs;
mod group;
pub use group::{GroupOrigin, GroupSubmission};
mod maintenance;
mod metadata;
mod native;
mod recover;
mod segments;
pub use authority::DirectoryAuthority;
pub use checkpoint::{
    CheckpointCandidateProfile, CheckpointOutcome, CheckpointPhases, CheckpointPoint,
    CheckpointProfile, CheckpointReport, CheckpointTrigger, CheckpointVerification,
};
pub use coordinator::{
    CommitOutcome, CommitPoint, CommitSummary, EngineStore, LifecycleCheck, RecoveryReport,
    RollingClockCheck, SourceControlCheck, StoreLifecycle, StoreOptions, TransactionCheck,
};
pub use directory::OwnedDirectory;
#[cfg(unix)]
pub use directory::{NativePreflight, inspect_native_preflight};
pub use fs::{DirectoryLock, StorageDir, StorageEntry, StorageEntryKind, StorageFile, StorageFs};
pub use segments::BaseReadPin;
pub(crate) use segments::{RootLimits as SegmentRootLimits, SegmentRoot};
mod retire;
pub use native::NativeFs;
#[cfg(unix)]
pub use native::native_volume_available_bytes;
mod metadata_codec;
mod metadata_validate;
pub use metadata::*;
pub use metadata_codec::{decode_metadata, encode_metadata};
pub use metadata_validate::validate_metadata_set;

mod inspect;
pub use inspect::{ArtifactUsage, ColdSource, ColdSourceReport, RetentionInventory};

#[cfg_attr(not(unix), allow(dead_code))]
mod backup;
pub use backup::{BackupLimits, BackupPoint, BackupReport};
#[cfg(unix)]
pub use backup::{
    RestoreReport, inspect_backup, inspect_backup_with_options, restore_backup,
    restore_backup_observed, verify_backup, verify_backup_with_options,
};

mod restoration;
pub use restoration::{RestorePoint, RestoreStatus};
