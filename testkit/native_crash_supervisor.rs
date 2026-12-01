//! Test-only supervisor: owns each child and kills only that Child handle.
#![allow(dead_code)] // Each integration binary runs one enumerated profile.
use std::{
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc,
    thread::JoinHandle,
    time::Duration,
};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Prepared,
    BeforeAppend,
    Written,
    Synchronized,
    Published,
    Response,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckpointPhase {
    Frozen,
    Written,
    Verified,
    Synchronized,
    Renamed,
    CheckpointsDirectory,
    WalSynchronized,
    WalDirectory,
    ManifestSynchronized,
    ManifestReplaced,
    RootSynchronized,
    WriterSwitched,
    RetirementVerified,
    RetiredCheckpoint,
    RetiredWal,
    RetirementSynchronized,
    Response,
}
impl CheckpointPhase {
    pub const ALL: [Self; 17] = [
        Self::Frozen,
        Self::Written,
        Self::Verified,
        Self::Synchronized,
        Self::Renamed,
        Self::CheckpointsDirectory,
        Self::WalSynchronized,
        Self::WalDirectory,
        Self::ManifestSynchronized,
        Self::ManifestReplaced,
        Self::RootSynchronized,
        Self::WriterSwitched,
        Self::RetirementVerified,
        Self::RetiredCheckpoint,
        Self::RetiredWal,
        Self::RetirementSynchronized,
        Self::Response,
    ];
    pub fn name(self) -> &'static str {
        match self {
            Self::Frozen => "cp_frozen",
            Self::Written => "cp_written",
            Self::Verified => "cp_verified",
            Self::Synchronized => "cp_synchronized",
            Self::Renamed => "cp_renamed",
            Self::CheckpointsDirectory => "cp_directory",
            Self::WalSynchronized => "cp_wal_synchronized",
            Self::WalDirectory => "cp_wal_directory",
            Self::ManifestSynchronized => "cp_manifest_synchronized",
            Self::ManifestReplaced => "cp_manifest_replaced",
            Self::RootSynchronized => "cp_root_synchronized",
            Self::WriterSwitched => "cp_writer_switched",
            Self::RetirementVerified => "cp_retirement_verified",
            Self::RetiredCheckpoint => "cp_retired_checkpoint",
            Self::RetiredWal => "cp_retired_wal",
            Self::RetirementSynchronized => "cp_retirement_synchronized",
            Self::Response => "cp_response",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|phase| phase.name() == value)
    }
    pub fn from_point(point: rowvane_core::storage::CheckpointPoint) -> Self {
        use rowvane_core::storage::CheckpointPoint as P;
        match point {
            P::Frozen => Self::Frozen,
            P::CheckpointWritten => Self::Written,
            P::CheckpointVerified => Self::Verified,
            P::CheckpointSynchronized => Self::Synchronized,
            P::CheckpointRenamed => Self::Renamed,
            P::CheckpointsSynchronized => Self::CheckpointsDirectory,
            P::WalSynchronized => Self::WalSynchronized,
            P::WalDirectorySynchronized => Self::WalDirectory,
            P::ManifestSynchronized => Self::ManifestSynchronized,
            P::ManifestReplaced => Self::ManifestReplaced,
            P::RootSynchronized => Self::RootSynchronized,
            P::WriterSwitched => Self::WriterSwitched,
            P::RetirementVerified => Self::RetirementVerified,
            P::RetiredCheckpoint => Self::RetiredCheckpoint,
            P::RetiredWal => Self::RetiredWal,
            P::RetirementSynchronized => Self::RetirementSynchronized,
        }
    }
    pub fn manifest_replaced(self) -> bool {
        Self::ALL.iter().position(|phase| *phase == self).unwrap()
            >= Self::ALL
                .iter()
                .position(|phase| *phase == Self::ManifestReplaced)
                .unwrap()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ColdPhase {
    Backup(rowvane_core::storage::BackupPoint),
    Restore(rowvane_core::storage::RestorePoint),
    BackupResponse,
    RestoreResponse,
}
impl ColdPhase {
    pub const ALL: [Self; 23] = [
        Self::Backup(rowvane_core::storage::BackupPoint::TargetPrepared),
        Self::Backup(rowvane_core::storage::BackupPoint::FilesCopied),
        Self::Backup(rowvane_core::storage::BackupPoint::IndexSynchronized),
        Self::Backup(rowvane_core::storage::BackupPoint::HistoryVerified),
        Self::Backup(rowvane_core::storage::BackupPoint::IndexVerified),
        Self::Backup(rowvane_core::storage::BackupPoint::DependenciesSynchronized),
        Self::Backup(rowvane_core::storage::BackupPoint::CompletionWritten),
        Self::Backup(rowvane_core::storage::BackupPoint::CompletionSynchronized),
        Self::Backup(rowvane_core::storage::BackupPoint::CompletionVerified),
        Self::Backup(rowvane_core::storage::BackupPoint::CompletionReplaced),
        Self::Backup(rowvane_core::storage::BackupPoint::RootSynchronized),
        Self::Backup(rowvane_core::storage::BackupPoint::ParentSynchronized),
        Self::BackupResponse,
        Self::Restore(rowvane_core::storage::RestorePoint::PackageVerified),
        Self::Restore(rowvane_core::storage::RestorePoint::TargetPrepared),
        Self::Restore(rowvane_core::storage::RestorePoint::LockSynchronized),
        Self::Restore(rowvane_core::storage::RestorePoint::MarkerWritten),
        Self::Restore(rowvane_core::storage::RestorePoint::MarkerSynchronized),
        Self::Restore(rowvane_core::storage::RestorePoint::MarkerDurable),
        Self::Restore(rowvane_core::storage::RestorePoint::FilesCopied),
        Self::Restore(rowvane_core::storage::RestorePoint::Recovered),
        Self::Restore(rowvane_core::storage::RestorePoint::Verified),
        Self::RestoreResponse,
    ];
    pub fn name(self) -> &'static str {
        use rowvane_core::storage::{BackupPoint as B, RestorePoint as R};
        match self {
            Self::Backup(B::TargetPrepared) => "backup_target_prepared",
            Self::Backup(B::FilesCopied) => "backup_files_copied",
            Self::Backup(B::IndexSynchronized) => "backup_index_synchronized",
            Self::Backup(B::HistoryVerified) => "backup_history_verified",
            Self::Backup(B::IndexVerified) => "backup_index_verified",
            Self::Backup(B::DependenciesSynchronized) => "backup_dependencies_synchronized",
            Self::Backup(B::CompletionWritten) => "backup_completion_written",
            Self::Backup(B::CompletionSynchronized) => "backup_completion_synchronized",
            Self::Backup(B::CompletionVerified) => "backup_completion_verified",
            Self::Backup(B::CompletionReplaced) => "backup_completion_replaced",
            Self::Backup(B::RootSynchronized) => "backup_root_synchronized",
            Self::Backup(B::ParentSynchronized) => "backup_parent_synchronized",
            Self::BackupResponse => "backup_response",
            Self::Restore(R::PackageVerified) => "restore_package_verified",
            Self::Restore(R::TargetPrepared) => "restore_target_prepared",
            Self::Restore(R::LockSynchronized) => "restore_lock_synchronized",
            Self::Restore(R::MarkerWritten) => "restore_marker_written",
            Self::Restore(R::MarkerSynchronized) => "restore_marker_synchronized",
            Self::Restore(R::MarkerDurable) => "restore_marker_durable",
            Self::Restore(R::FilesCopied) => "restore_files_copied",
            Self::Restore(R::Recovered) => "restore_recovered",
            Self::Restore(R::Verified) => "restore_verified",
            Self::RestoreResponse => "restore_response",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.name() == value)
    }
    pub fn is_backup(self) -> bool {
        matches!(self, Self::Backup(_) | Self::BackupResponse)
    }
    pub fn completion_replaced(self) -> bool {
        use rowvane_core::storage::BackupPoint as B;
        matches!(
            self,
            Self::Backup(B::CompletionReplaced | B::RootSynchronized | B::ParentSynchronized)
                | Self::BackupResponse
        )
    }
    pub fn authority_installed(self) -> bool {
        use rowvane_core::storage::RestorePoint as R;
        matches!(
            self,
            Self::Restore(R::FilesCopied | R::Recovered | R::Verified) | Self::RestoreResponse
        )
    }
}

pub fn filesystem_name(path: &Path) -> String {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        use std::os::fd::AsRawFd;
        let directory = File::open(path).unwrap();
        let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: the descriptor remains open and stats is aligned writable
        // storage for this host's statfs. Read it only on a successful return.
        assert_eq!(
            unsafe { libc::fstatfs(directory.as_raw_fd(), stats.as_mut_ptr()) },
            0
        );
        // SAFETY: successful fstatfs initializes the complete structure.
        let stats = unsafe { stats.assume_init() };
        #[cfg(target_os = "macos")]
        {
            String::from_utf8(
                stats
                    .f_fstypename
                    .iter()
                    .map(|v| *v as u8)
                    .take_while(|v| *v != 0)
                    .collect(),
            )
            .unwrap()
        }
        #[cfg(target_os = "linux")]
        {
            format!("linux-statfs-type-0x{:x}", stats.f_type)
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = path;
        "unrecorded-platform".into()
    }
}
impl Phase {
    pub const ALL: [Self; 6] = [
        Self::Prepared,
        Self::BeforeAppend,
        Self::Written,
        Self::Synchronized,
        Self::Published,
        Self::Response,
    ];
    pub fn name(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::BeforeAppend => "before_append",
            Self::Written => "written",
            Self::Synchronized => "synchronized",
            Self::Published => "published",
            Self::Response => "response",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|phase| phase.name() == value)
    }
}
pub struct Supervisor {
    child: Child,
    reader: Option<JoinHandle<()>>,
    stopped: bool,
}
impl Supervisor {
    pub fn launch_cold(executable: &Path, root: &Path, phase: ColdPhase, stderr: &Path) -> Self {
        Self::launch_controlled(
            executable,
            root,
            "owned_cold_backup_restore_child",
            phase.name(),
            7,
            stderr,
        )
    }

    pub fn launch_checkpoint(
        executable: &Path,
        root: &Path,
        phase: CheckpointPhase,
        stderr: &Path,
    ) -> Self {
        Self::launch_controlled(
            executable,
            root,
            "owned_checkpoint_child",
            phase.name(),
            7,
            stderr,
        )
    }
    pub fn launch(executable: &Path, root: &Path, phase: Phase, stderr: &Path) -> Self {
        Self::launch_controlled(
            executable,
            root,
            "owned_crash_child",
            phase.name(),
            if matches!(phase, Phase::Published | Phase::Response) {
                7
            } else {
                6
            },
            stderr,
        )
    }
    pub(crate) fn launch_controlled(
        executable: &Path,
        root: &Path,
        child_test: &str,
        phase: &str,
        commit: u64,
        stderr: &Path,
    ) -> Self {
        let mut child = Command::new(executable)
            .args(["--exact", child_test, "--nocapture"])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ROWVANE_CRASH_CHILD_ROOT", root)
            .env("ROWVANE_CRASH_CHILD_PHASE", phase)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(File::create(stderr).unwrap())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, receiver) = mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut line = String::new();
                match (&mut reader).take(16_385).read_line(&mut line) {
                    Ok(0) | Err(_) => {
                        let _ = sender.try_send(Err("child exited before boundary"));
                        return;
                    }
                    Ok(_) if line.len() > 16_384 || !line.ends_with('\n') => {
                        let _ = sender.try_send(Err("invalid child boundary message"));
                        return;
                    }
                    Ok(_) => {
                        if let Some(message) = line.strip_prefix("ROWVANE_PHASE ") {
                            let _ = sender.try_send(
                                serde_json::from_str::<serde_json::Value>(message)
                                    .map_err(|_| "invalid child JSON"),
                            );
                            return;
                        }
                    }
                }
            }
        });
        let supervisor = Self {
            child,
            reader: Some(reader),
            stopped: false,
        };
        let message = receiver
            .recv_timeout(Duration::from_secs(15))
            .expect("owned child boundary timed out")
            .expect("child did not reach requested boundary");
        assert_eq!(message["phase"], phase);
        assert_eq!(message["commit"], commit);
        supervisor
    }
    pub fn kill_and_wait(&mut self) -> ExitStatus {
        self.child.kill().expect("terminate only owned test child");
        let status = self.child.wait().unwrap();
        self.stopped = true;
        if let Some(reader) = self.reader.take() {
            reader.join().unwrap();
        }
        status
    }
}
impl Drop for Supervisor {
    fn drop(&mut self) {
        if !self.stopped {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}
