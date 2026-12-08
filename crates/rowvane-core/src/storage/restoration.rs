use super::*;
use crate::durable::Id;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestoreStatus {
    pub instance_id: Id,
    pub commit: u64,
    pub backup_index_sha256: String,
    pub logical_sha256: String,
    pub derived_sha256: String,
    pub reconciliation_required: bool,
}
impl<F: StorageFs> EngineStore<F> {
    pub fn restore_status(&self) -> Option<&RestoreStatus> {
        self.restore_status.as_ref()
    }

    pub fn write_authority(&self) -> Option<&super::ReconciledWriteAuthority> {
        match self.directory.metadata.manifest.manifest_contents() {
            super::MetadataRecord::ManifestV5(manifest) => Some(&manifest.authority),
            _ => None,
        }
    }

    /// The workspace coordinator supplies the exact guard and the digest of
    /// its synchronized decision receipt after preparing the gateway authority.
    pub fn authorize_reconciled_writes(
        &mut self,
        expected: &RestoreStatus,
        epoch: Id,
        decision_sha256: &str,
    ) -> crate::Result<()> {
        use super::{
            MetadataKind, MetadataRecord, ReconciledManifest, ReconciledWriteAuthority, StorageDir,
            StorageFile,
            authority::hash,
            checkpoint::available_slot,
            directory::{read_record, write_record},
        };
        if self.faulted {
            return Err(faulted());
        }
        let budget = self.options.limits.max_staged_bytes;
        let guard_digest = hash(&encode_marker(expected, budget)?);
        let authority = ReconciledWriteAuthority {
            epoch,
            restored_commit: DecimalU64::new(expected.commit),
            decision_sha256: decision_sha256.into(),
        };
        let base = match self.directory.metadata.manifest.manifest_contents() {
            MetadataRecord::ManifestV5(current)
                if current.authority == authority
                    && current.restore_marker_sha256 == guard_digest =>
            {
                return self
                    .directory
                    .fs
                    .sync_dir(StorageDir::Root)
                    .map_err(|_| authority_unknown());
            }
            MetadataRecord::ManifestV4(current)
                if current.restore_marker_sha256 == guard_digest
                    && self.restore_status.as_ref() == Some(expected)
                    && self.state.commit() == expected.commit =>
            {
                current.source_manifest.clone()
            }
            _ => {
                return Err(Error::new(
                    "RECONCILIATION_AUTHORITY_MISMATCH",
                    "the supplied decision does not match the restored history and authority",
                ));
            }
        };
        let manifest = MetadataRecord::ManifestV5(ReconciledManifest {
            format_version: DecimalU64::new(5),
            semantic_version: DecimalU64::new(1),
            instance_id: self.instance_id().clone(),
            source_manifest: base,
            restore_marker_sha256: guard_digest,
            authority,
        });
        let manifest = super::authority::authenticate_manifest(
            manifest,
            self.options.workspace_key.as_deref(),
        )?;
        let generation = self.directory.metadata.current().wal.generation.get();
        let fs = &mut self.directory.fs;
        let pending = available_slot(fs, |slot| StorageFile::ManifestAttempt { generation, slot })?;
        write_record(fs, pending, &manifest)?;
        if read_record(fs, pending, MetadataKind::Manifest, budget)?.0 != manifest {
            return Err(corrupt());
        }
        if fs.rename(pending, StorageFile::Manifest).is_err()
            || fs.sync_dir(StorageDir::Root).is_err()
        {
            self.faulted = true;
            return Err(authority_unknown());
        }
        self.directory.metadata.manifest = manifest;
        self.directory.restore_status = None;
        self.restore_status = None;
        Ok(())
    }
}
fn authority_unknown() -> crate::Error {
    crate::Error::new(
        "RECONCILIATION_OUTCOME_UNKNOWN",
        "reopen before retrying the same write authority",
    )
}
fn faulted() -> crate::Error {
    crate::Error::new(
        "WRITER_FAULTED",
        "reopen the engine before authorizing writes",
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    const GOLDEN: &[u8] = include_bytes!("../../tests/fixtures/backup/RESTORE_REQUIRED-v1.bin");
    fn expected() -> RestoreStatus {
        RestoreStatus {
            instance_id: Id::new("11111111-1111-4111-8111-111111111111").unwrap(),
            commit: 0,
            backup_index_sha256: "00a77aa8664e127f21be7fc61e37df71e774082a343e43ffba75571f7d118ccc"
                .into(),
            logical_sha256: "73200de24bf552af70f2a0f9579d26acfb51f71eea7c6825d6124d1c4af37b8f"
                .into(),
            derived_sha256: "1e2e1a67b95e3f4e38050edee4a4aed7a032d8a48cb5c17243ba441e987b6e02"
                .into(),
            reconciliation_required: true,
        }
    }
    #[test]
    fn restore_guard_matches_independent_bytes_and_all_truncations_corruptions_refuse() {
        assert_eq!(encode_marker(&expected(), 256 * 1_048_576).unwrap(), GOLDEN);
        assert_eq!(
            decode_marker(&mut Cursor::new(GOLDEN), 256 * 1_048_576).unwrap(),
            expected()
        );
        for n in 0..GOLDEN.len() {
            assert!(
                decode_marker(&mut Cursor::new(&GOLDEN[..n]), 256 * 1_048_576).is_err(),
                "cut{n}"
            );
            let mut bad = GOLDEN.to_vec();
            bad[n] ^= 1;
            assert!(
                decode_marker(&mut Cursor::new(bad), 256 * 1_048_576).is_err(),
                "corrupt{n}"
            );
        }
        assert!(decode_marker(&mut Cursor::new(GOLDEN), 128).is_err());
    }
}
use crate::{
    Error, Result,
    durable::{DecimalU64, DurableState},
    limits::Limits,
};
use serde::{Deserialize, Serialize};
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerWire {
    kind: String,
    format_version: String,
    semantic_version: String,
    instance_id: Id,
    commit: DecimalU64,
    backup_index_sha256: String,
    logical_sha256: String,
    derived_sha256: String,
    reconciliation_required: bool,
}
pub(super) fn corrupt() -> Error {
    Error::new(
        "CORRUPT_RESTORE_MARKER",
        "restore guard does not match its required schema or recovered history; preserve evidence",
    )
}
fn map_error(error: Error) -> Error {
    match error.code.as_str() {
        "BACKUP_RESOURCE_LIMIT" => Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "restore marker exceeds staged reconstruction estimate",
        ),
        "UNSUPPORTED_BACKUP_FORMAT" => Error::new(
            "UNSUPPORTED_RESTORE_FORMAT",
            "unsupported restore marker format",
        ),
        "UNSUPPORTED_SEMANTICS" => error,
        "BACKUP_IO" => Error::new("STORAGE_IO", "restore marker read/write failed"),
        _ => corrupt(),
    }
}
fn validate(status: &RestoreStatus) -> Result<()> {
    if !status.reconciliation_required
        || ![
            &status.backup_index_sha256,
            &status.logical_sha256,
            &status.derived_sha256,
        ]
        .into_iter()
        .all(|h| {
            h.len() == 64
                && h.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
    {
        return Err(corrupt());
    }
    Ok(())
}
pub(super) fn encode_marker(status: &RestoreStatus, max_staged: u64) -> Result<Vec<u8>> {
    validate(status)?;
    if max_staged < 32768 {
        return Err(Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "restore marker staging estimate is insufficient",
        ));
    }
    let wire = MarkerWire {
        kind: "restore_required".into(),
        format_version: "1".into(),
        semantic_version: "1".into(),
        instance_id: status.instance_id.clone(),
        commit: DecimalU64::new(status.commit),
        backup_index_sha256: status.backup_index_sha256.clone(),
        logical_sha256: status.logical_sha256.clone(),
        derived_sha256: status.derived_sha256.clone(),
        reconciliation_required: true,
    };
    super::backup::format::encode_envelope(
        b"RVNREST1",
        b"RVNREND1",
        &wire,
        &BackupLimits {
            max_staged_bytes: max_staged,
            ..BackupLimits::default()
        },
    )
    .map_err(map_error)
}
pub(super) fn decode_marker(
    reader: &mut impl std::io::Read,
    max_staged: u64,
) -> Result<RestoreStatus> {
    let value = super::backup::format::decode_envelope(
        reader,
        b"RVNREST1",
        b"RVNREND1",
        &BackupLimits {
            max_staged_bytes: max_staged,
            ..BackupLimits::default()
        },
    )
    .map_err(map_error)?;
    for (key, code) in [
        ("format_version", "UNSUPPORTED_RESTORE_FORMAT"),
        ("semantic_version", "UNSUPPORTED_SEMANTICS"),
    ] {
        if let Some(version) = value.get(key).and_then(|v| v.as_str())
            && version != "1"
        {
            return Err(Error::new(code, "unsupported restore marker version"));
        }
    }
    let wire: MarkerWire = serde_json::from_value(value).map_err(|_| corrupt())?;
    if wire.kind != "restore_required" {
        return Err(corrupt());
    }
    let status = RestoreStatus {
        instance_id: wire.instance_id,
        commit: wire.commit.get(),
        backup_index_sha256: wire.backup_index_sha256,
        logical_sha256: wire.logical_sha256,
        derived_sha256: wire.derived_sha256,
        reconciliation_required: wire.reconciliation_required,
    };
    validate(&status)?;
    Ok(status)
}
pub(super) fn read_status<F: StorageFs>(fs: &mut F, budget: u64) -> Result<Option<RestoreStatus>> {
    if !fs.file_exists(StorageFile::RestoreRequired)? {
        return Ok(None);
    }
    let mut reader = fs.open_readonly(StorageFile::RestoreRequired)?;
    decode_marker(&mut reader, budget).map(Some)
}
pub(super) fn validate_state(
    status: &RestoreStatus,
    state: &DurableState,
    checkpoint: &crate::checkpoint::CheckpointSummary,
    segment_root: Option<&super::segments::SegmentRoot>,
    limits: &Limits,
    retained: u64,
) -> Result<()> {
    if status.commit != state.commit() {
        return Err(corrupt());
    }
    if checkpoint.cut == state.commit() {
        if checkpoint.logical_sha256 != status.logical_sha256
            || checkpoint.derived_sha256 != status.derived_sha256
        {
            return Err(corrupt());
        }
    } else {
        let summary = crate::checkpoint::write_checkpoint_with_root(
            &mut std::io::sink(),
            &status.instance_id,
            state,
            segment_root,
            crate::checkpoint::CheckpointBudget {
                max_staged_bytes: limits
                    .max_staged_bytes
                    .saturating_sub(retained)
                    .saturating_sub(8192),
            },
        )
        .map_err(|e| {
            if e.code == "MEMORY_LIMIT" {
                Error::new(
                    "RECOVERY_RESOURCE_INCOMPATIBLE",
                    "guarded history verification exceeds staging estimate",
                )
            } else {
                e
            }
        })?;
        if summary.logical_sha256 != status.logical_sha256
            || summary.derived_sha256 != status.derived_sha256
        {
            return Err(corrupt());
        }
    }
    Ok(())
}
pub(super) fn required() -> Error {
    Error::new(
        "RESTORE_RECONCILIATION_REQUIRED",
        "restored history requires explicit client/gateway reconciliation before any mutation or retry",
    )
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestorePoint {
    PackageVerified,
    TargetPrepared,
    LockSynchronized,
    MarkerWritten,
    MarkerSynchronized,
    MarkerDurable,
    FilesCopied,
    Recovered,
    Verified,
}
#[cfg(unix)]
pub(super) struct RestoreTarget<F: StorageFs> {
    pub fs: F,
    pub lock: F::Lock,
}
#[cfg(unix)]
impl<F: StorageFs> RestoreTarget<F> {
    pub fn begin(
        mut fs: F,
        status: &RestoreStatus,
        budget: u64,
        observe: &mut impl FnMut(RestorePoint),
    ) -> Result<Self> {
        let marker = encode_marker(status, budget)?;
        if !fs.root_empty()? {
            return Err(Error::new(
                "DIRECTORY_NOT_EMPTY",
                "restore requires an absent or empty selected directory",
            ));
        }
        fs.prepare_root()?;
        fs.sync_parent()?;
        observe(RestorePoint::TargetPrepared);
        let mut lock = fs.create_lock()?;
        lock.synchronize()
            .map_err(|_| Error::new("STORAGE_IO", "restore lock synchronization failed"))?;
        observe(RestorePoint::LockSynchronized);
        use crate::journal::JournalIo;
        use std::io::Write;
        let mut file = fs.create_file(StorageFile::RestoreRequired)?;
        file.write_all(&marker)
            .map_err(|_| Error::new("STORAGE_IO", "restore marker write failed"))?;
        observe(RestorePoint::MarkerWritten);
        file.sync_all()
            .map_err(|_| Error::new("STORAGE_IO", "restore marker synchronization failed"))?;
        observe(RestorePoint::MarkerSynchronized);
        drop(file);
        fs.sync_dir(StorageDir::Root)?;
        observe(RestorePoint::MarkerDurable);
        Ok(Self { fs, lock })
    }
    pub fn recover(self, options: StoreOptions) -> Result<EngineStore<F>> {
        let directory =
            OwnedDirectory::open_locked(self.fs, self.lock, options.limits.max_staged_bytes)?;
        EngineStore::recover(directory, options)
    }
}
#[cfg(test)]
use crate::storage_model as model;
#[cfg(all(test, unix))]
mod barrier_tests {
    use super::*;
    #[test]
    fn every_marker_install_io_failure_leaves_no_usable_unmarked_authority() {
        let golden = include_bytes!("../../tests/fixtures/backup/RESTORE_REQUIRED-v1.bin");
        let status = decode_marker(&mut std::io::Cursor::new(golden), 256 * 1_048_576).unwrap();
        let disk = model::ModelFs::new();
        let mut phases = Vec::new();
        let target = RestoreTarget::begin(disk.clone(), &status, 256 * 1_048_576, &mut |p| {
            phases.push(p)
        })
        .unwrap();
        let trace = disk.trace();
        assert_eq!(disk.files()["RESTORE_REQUIRED"], golden);
        assert!(!disk.files().contains_key("MANIFEST"));
        assert_eq!(phases.last(), Some(&RestorePoint::MarkerDurable));
        drop(target);
        disk.crash();
        assert_eq!(disk.files()["RESTORE_REQUIRED"], golden);
        for (cut, point) in trace.iter().enumerate() {
            let disk = model::ModelFs::new();
            disk.fail_at(cut);
            let result = RestoreTarget::begin(disk.clone(), &status, 256 * 1_048_576, &mut |_| {});
            assert!(result.is_err(), "marker cut{cut}:{point}");
            drop(result);
            disk.crash();
            assert!(!disk.files().contains_key("MANIFEST"));
            assert!(
                EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).is_err(),
                "marker cut{cut}: unmarked usable authority"
            );
        }
        eprintln!(
            "restore marker model before/after I/O cuts: {}",
            trace.len()
        );
    }
}
