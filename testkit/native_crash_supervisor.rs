//! Test-only supervisor: owns each child and kills only that Child handle.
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
    pub fn launch(executable: &Path, root: &Path, phase: Phase, stderr: &Path) -> Self {
        let mut child = Command::new(executable)
            .args(["--exact", "owned_crash_child", "--nocapture"])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ROWVANE_CRASH_CHILD_ROOT", root)
            .env("ROWVANE_CRASH_CHILD_PHASE", phase.name())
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
        assert_eq!(message["phase"], phase.name());
        assert_eq!(
            message["commit"],
            if matches!(phase, Phase::Published | Phase::Response) {
                6
            } else {
                5
            }
        );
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
