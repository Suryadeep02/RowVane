use rowvane_core::{durable::Id, storage::OwnedDirectory};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/storage-tests");
        fs::create_dir_all(&parent).unwrap();
        loop {
            let path = parent.join(format!(
                "{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("temporary directory: {e}"),
            }
        }
    }
    fn database(&self) -> PathBuf {
        self.0.join("db")
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn id() -> Id {
    Id::new("11111111-1111-4111-8111-111111111111").unwrap()
}
fn failure<T>(result: rowvane_core::Result<T>) -> String {
    match result {
        Ok(_) => panic!("expected storage refusal"),
        Err(error) => error.code,
    }
}
fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &entry.path(), out);
            } else if entry.file_type().unwrap().is_file() {
                out.insert(
                    entry.path().strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}
fn probe(path: &Path, expected: &str) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "native_directory_lock_is_exclusive_across_processes",
            "--nocapture",
        ])
        .env("ROWVANE_TEST_STORAGE_CHILD", expected)
        .env("ROWVANE_TEST_STORAGE_PATH", path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if start.elapsed() > Duration::from_secs(10) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("owned lock probe timed out");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn native_directory_lock_is_exclusive_across_processes() {
    if let Ok(expected) = std::env::var("ROWVANE_TEST_STORAGE_CHILD") {
        let path = std::env::var_os("ROWVANE_TEST_STORAGE_PATH").unwrap();
        let result = OwnedDirectory::open(Path::new(&path));
        if expected == "locked" {
            assert_eq!(failure(result), "DATA_DIRECTORY_LOCKED");
        } else {
            assert_eq!(result.unwrap().instance_id(), &id());
        }
        return;
    }
    let temp = Temp::new();
    let mut owner = OwnedDirectory::initialize(temp.database(), id()).unwrap();
    assert_eq!(owner.instance_id(), &id());
    assert_eq!(owner.wal_size().unwrap(), owner.wal_header_bytes());
    probe(&temp.database(), "locked");
    drop(owner);
    probe(&temp.database(), "open");
}

#[cfg(unix)]
#[test]
fn dropping_owner_releases_lock_even_while_owned_child_inherits_its_descriptor() {
    let temp = Temp::new();
    let owner = OwnedDirectory::initialize(temp.database(), id()).unwrap();
    let mut pipe = [0; 2];
    // SAFETY: pipe writes exactly two descriptors into the supplied array.
    assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
    // SAFETY: after fork the child calls only async-signal-safe libc functions,
    // never Rust allocation, destructors, locks or inherited store methods.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        // SAFETY: these are our pipe descriptors; the byte buffer is valid for
        // one byte. _exit deliberately avoids inherited Rust destructors.
        unsafe {
            libc::close(pipe[1]);
            let mut byte = 0u8;
            libc::read(pipe[0], (&mut byte as *mut u8).cast(), 1);
            libc::close(pipe[0]);
            libc::_exit(0);
        }
    }
    struct Child {
        pid: libc::pid_t,
        input: libc::c_int,
    }
    impl Drop for Child {
        fn drop(&mut self) {
            // SAFETY: close wakes only the child we forked; waitpid reaps that exact
            // owned PID. The child performs no database operations.
            unsafe {
                libc::close(self.input);
                loop {
                    let result = libc::waitpid(self.pid, std::ptr::null_mut(), 0);
                    if result == self.pid
                        || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
                    {
                        break;
                    }
                }
            }
        }
    }
    // SAFETY: parent no longer needs its read side; Child owns the write side.
    unsafe {
        libc::close(pipe[0]);
    }
    let _child = Child {
        pid,
        input: pipe[1],
    };
    drop(owner);
    let reopened = OwnedDirectory::open(temp.database()).unwrap();
    assert_eq!(reopened.instance_id(), &id());
}

#[test]
fn initialization_refuses_unknown_nonempty_directories_and_preserves_incomplete_evidence() {
    let temp = Temp::new();
    fs::create_dir(temp.database()).unwrap();
    fs::write(temp.database().join("foreign.txt"), b"preserve me").unwrap();
    let before = files(&temp.database());
    assert_eq!(
        failure(OwnedDirectory::initialize(temp.database(), id())),
        "DIRECTORY_NOT_EMPTY"
    );
    assert_eq!(files(&temp.database()), before);
    let temp = Temp::new();
    drop(OwnedDirectory::initialize(temp.database(), id()).unwrap());
    fs::remove_file(temp.database().join("MANIFEST")).unwrap();
    let before = files(&temp.database());
    assert_eq!(
        failure(OwnedDirectory::open(temp.database())),
        "INCOMPLETE_INITIALIZATION"
    );
    assert_eq!(files(&temp.database()), before);
    assert_eq!(
        failure(OwnedDirectory::initialize(temp.database(), id())),
        "DIRECTORY_NOT_EMPTY"
    );
    assert_eq!(files(&temp.database()), before);
}

#[test]
fn missing_or_corrupt_referenced_metadata_fails_closed_without_rewriting_files() {
    for name in [
        "IDENTITY",
        "checkpoints/checkpoint-00000000000000000000.bin",
        "wal/wal-00000000000000000001.log",
    ] {
        let temp = Temp::new();
        drop(OwnedDirectory::initialize(temp.database(), id()).unwrap());
        fs::remove_file(temp.database().join(name)).unwrap();
        let before = files(&temp.database());
        assert_eq!(
            failure(OwnedDirectory::open(temp.database())),
            "MISSING_REFERENCED_FILE"
        );
        assert_eq!(files(&temp.database()), before);
    }
    let temp = Temp::new();
    drop(OwnedDirectory::initialize(temp.database(), id()).unwrap());
    let path = temp.database().join("MANIFEST");
    let mut bytes = fs::read(&path).unwrap();
    bytes[40] ^= 1;
    fs::write(path, bytes).unwrap();
    let before = files(&temp.database());
    assert_eq!(
        failure(OwnedDirectory::open(temp.database())),
        "CORRUPT_METADATA"
    );
    assert_eq!(files(&temp.database()), before);
}

#[test]
fn manifest_authority_ignores_orphans_and_missing_non_authoritative_directories() {
    let temp = Temp::new();
    drop(OwnedDirectory::initialize(temp.database(), id()).unwrap());
    let orphan = temp.database().join("wal/wal-99999999999999999999.log");
    fs::write(&orphan, b"not authoritative").unwrap();
    fs::remove_dir(temp.database().join("diagnostics")).unwrap();
    fs::remove_dir(temp.database().join("staging")).unwrap();
    let before = files(&temp.database());
    let owner = OwnedDirectory::open(temp.database()).unwrap();
    assert_eq!(owner.instance_id(), &id());
    assert_eq!(files(&temp.database()), before);
    assert!(!temp.database().join("diagnostics").exists());
}

#[cfg(unix)]
#[test]
fn native_storage_is_owner_only_and_rejects_symlink_roots_components_and_files() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = Temp::new();
    fs::create_dir(temp.database()).unwrap();
    drop(OwnedDirectory::initialize(temp.database(), id()).unwrap());
    assert_eq!(
        fs::metadata(temp.database()).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for path in files(&temp.database()).keys() {
        assert_eq!(
            fs::metadata(temp.database().join(path))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    let link = temp.0.join("alias");
    symlink(temp.database(), &link).unwrap();
    assert_eq!(failure(OwnedDirectory::open(&link)), "SYMLINK_REJECTED");
    let identity = fs::read(temp.database().join("IDENTITY")).unwrap();
    let external = temp.0.join("external");
    fs::write(&external, &identity).unwrap();
    fs::remove_file(temp.database().join("IDENTITY")).unwrap();
    symlink(&external, temp.database().join("IDENTITY")).unwrap();
    assert_eq!(
        failure(OwnedDirectory::open(temp.database())),
        "SYMLINK_REJECTED"
    );
    assert_eq!(fs::read(&external).unwrap(), identity);
    fs::remove_file(temp.database().join("IDENTITY")).unwrap();
    fs::write(temp.database().join("IDENTITY"), identity).unwrap();
    fs::set_permissions(
        temp.database().join("IDENTITY"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let outside = temp.0.join("outside-checkpoints");
    fs::rename(temp.database().join("checkpoints"), &outside).unwrap();
    symlink(&outside, temp.database().join("checkpoints")).unwrap();
    assert_eq!(
        failure(OwnedDirectory::open(temp.database())),
        "SYMLINK_REJECTED"
    );
}
