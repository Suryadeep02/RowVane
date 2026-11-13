use serde_json::Value;
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    path::PathBuf,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver},
    },
    thread::JoinHandle,
    time::Duration,
};
const MAX_REPLY: usize = 16 * 1_048_576;
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

pub struct OracleClient {
    child: Child,
    input: Option<ChildStdin>,
    receiver: Receiver<Result<Vec<u8>, String>>,
    reader: Option<JoinHandle<()>>,
    directory: PathBuf,
    sequence: u64,
    timeout: Duration,
}
impl OracleClient {
    pub fn new() -> Result<Self, String> {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .map_err(|e| e.to_string())?;
        let python = std::env::var_os("ROWVANE_ORACLE_PYTHON")
            .map(PathBuf::from)
            .unwrap_or_else(|| root.join(".tools/python/bin/python"));
        if !python.is_absolute() || !python.is_file() {
            return Err("ORACLE_SETUP: install requirements-oracle.txt in .tools/python or set an absolute ROWVANE_ORACLE_PYTHON".into());
        }
        let base = root.join(".tools/oracle-tmp");
        fs::create_dir_all(&base).map_err(|e| e.to_string())?;
        let directory = loop {
            let path = base.join(format!(
                "{}-{}",
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => break path,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.to_string()),
            }
        };
        let stderr = File::create(directory.join("stderr.log")).map_err(|e| e.to_string())?;
        let mut child = Command::new(python)
            .args(["-I", "-B", "-X", "utf8"])
            .arg(root.join("testkit/oracle.py"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("TMPDIR", &directory)
            .current_dir(&directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .spawn()
            .map_err(|e| e.to_string())?;
        let input = child
            .stdin
            .take()
            .ok_or("CHECKER_SETUP: missing input pipe")?;
        let stdout = child
            .stdout
            .take()
            .ok_or("CHECKER_SETUP: missing output pipe")?;
        let (sender, receiver) = mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut bytes = Vec::new();
                let message = match (&mut reader)
                    .take(MAX_REPLY as u64 + 1)
                    .read_until(b'\n', &mut bytes)
                {
                    Ok(0) => {
                        let _ = sender.try_send(Err("CHECKER_EXIT".into()));
                        break;
                    }
                    Ok(_) if bytes.len() > MAX_REPLY || !bytes.ends_with(b"\n") => {
                        Err("CHECKER_PROTOCOL: oversized or incomplete frame".into())
                    }
                    Ok(_) => Ok(bytes),
                    Err(_) => Err("CHECKER_EXIT".into()),
                };
                let stop = message.is_err();
                if sender.try_send(message).is_err() || stop {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            input: Some(input),
            receiver,
            reader: Some(reader),
            directory,
            sequence: 0,
            timeout: Duration::from_secs(10),
        })
    }
    pub fn exchange(&mut self, payload: &Value) -> Result<Value, String> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or("CHECKER_PROTOCOL: sequence exhausted")?;
        let identity = self.sequence.to_string();
        let envelope = serde_json::json!({"request_id":identity,"payload":payload});
        let mut bytes = serde_json::to_vec(&envelope).map_err(|_| "CHECKER_PROTOCOL")?;
        if bytes.len() >= MAX_REPLY {
            return Err("CHECKER_LIMIT".into());
        }
        bytes.push(b'\n');
        let input = self.input.as_mut().ok_or("CHECKER_EXIT")?;
        input
            .write_all(&bytes)
            .and_then(|_| input.flush())
            .map_err(|_| "CHECKER_EXIT")?;
        let bytes = match self.receiver.recv_timeout(self.timeout) {
            Ok(result) => result?,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.terminate();
                return Err("CHECKER_TIMEOUT".into());
            }
            Err(_) => return Err("CHECKER_EXIT".into()),
        };
        let response: Value = serde_json::from_slice(&bytes).map_err(|_| "CHECKER_PROTOCOL")?;
        if response.get("request_id").and_then(Value::as_str) != Some(identity.as_str()) {
            return Err("CHECKER_PROTOCOL: response identity mismatch".into());
        }
        Ok(response)
    }
    pub fn set_timeout(&mut self, duration: Duration) {
        self.timeout = duration;
    }
    pub fn exited(&mut self) -> bool {
        self.child.try_wait().is_ok_and(|s| s.is_some())
    }
    fn terminate(&mut self) {
        self.input.take();
        if !self.exited() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}
impl Drop for OracleClient {
    fn drop(&mut self) {
        self.terminate();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        let _ = fs::remove_dir_all(&self.directory);
    }
}
