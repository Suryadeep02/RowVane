use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    net::SocketAddr,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

pub(crate) struct Session {
    pub(crate) bearer: [u8; 64],
    pub(crate) run_id: String,
    _lock: File,
}

pub(crate) fn random_id() -> io::Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = format!("{:032x}", u128::from_be_bytes(bytes));
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

fn private(metadata: &fs::Metadata, mode: u32) -> bool {
    // SAFETY: geteuid has no arguments and reads the process's effective identity.
    metadata.uid() == unsafe { libc::geteuid() } && metadata.mode() & 0o777 == mode
}

fn permission(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

pub(crate) fn start(runtime: &Path, data: &Path, address: SocketAddr) -> io::Result<Session> {
    let meta = fs::symlink_metadata(runtime)?;
    if !meta.is_dir() || !private(&meta, 0o700) {
        return Err(permission("runtime must be an owner-only directory (0700)"));
    }
    let runtime = runtime.canonicalize()?;
    let data = data.canonicalize()?;
    if runtime.starts_with(&data) || data.starts_with(&runtime) {
        return Err(permission(
            "runtime and engine directories must be disjoint",
        ));
    }

    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(runtime.join("session.lock"))?;
    let meta = lock.metadata()?;
    if !meta.is_file() || !private(&meta, 0o600) || meta.nlink() != 1 {
        return Err(permission("runtime lock must be a private regular file"));
    }
    lock.try_lock().map_err(|err| match err {
        std::fs::TryLockError::WouldBlock => io::Error::new(
            io::ErrorKind::WouldBlock,
            "runtime directory already in use",
        ),
        std::fs::TryLockError::Error(error) => error,
    })?;

    let path = runtime.join("session.json");
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_file() && private(&meta, 0o600) && meta.nlink() == 1 => {}
        Ok(_) => return Err(permission("session file must be a private regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut random = [0; 32];
    getrandom::fill(&mut random).map_err(io::Error::other)?;
    let mut bearer = [0; 64];
    let hex = b"0123456789abcdef";
    for (pair, byte) in bearer.as_chunks_mut::<2>().0.iter_mut().zip(random) {
        pair[0] = hex[(byte >> 4) as usize];
        pair[1] = hex[(byte & 0x0f) as usize];
    }
    let run_id = random_id()?;
    let temp = runtime.join(format!(".session-{run_id}"));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)?;
    let install = (|| {
        serde_json::to_writer(
            &mut file,
            &serde_json::json!({
                "api_major": 1, "address": address.to_string(), "run_id": run_id,
                "bearer_token": std::str::from_utf8(&bearer).expect("hex token"),
            }),
        )?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temp, &path)
    })();
    if install.is_err() {
        let _ = fs::remove_file(&temp);
    }
    install?;
    Ok(Session {
        bearer,
        run_id,
        _lock: lock,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
        path::PathBuf,
    };

    struct Roots(PathBuf);
    impl Roots {
        fn new() -> Self {
            let mut nonce = [0; 16];
            getrandom::fill(&mut nonce).unwrap();
            let path = std::env::temp_dir()
                .join(format!("rowvane-api-{:032x}", u128::from_be_bytes(nonce)));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn dir(&self, name: &str, mode: u32) -> PathBuf {
            let path = self.0.join(name);
            fs::create_dir(&path).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            path
        }
    }
    impl Drop for Roots {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn capability_file_is_private_locked_and_rotated_on_restart() {
        let roots = Roots::new();
        let data = roots.dir("data", 0o700);
        let runtime = roots.dir("runtime", 0o700);
        let addr = "127.0.0.1:32100".parse().unwrap();
        let first = start(&runtime, &data, addr).unwrap();
        let file = runtime.join("session.json");
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let read =
            || serde_json::from_slice::<serde_json::Value>(&fs::read(&file).unwrap()).unwrap();
        let value = read();
        assert_eq!(
            value["bearer_token"],
            std::str::from_utf8(&first.bearer).unwrap()
        );
        assert_eq!(value["run_id"], first.run_id);
        assert_eq!(value["address"], addr.to_string());
        assert!(start(&runtime, &data, addr).is_err());
        assert_eq!(value, read());
        let old = first.bearer;
        drop(first);
        let second = start(&runtime, &data, addr).unwrap();
        assert_ne!(old, second.bearer);
        assert_ne!(value["run_id"], read()["run_id"]);
    }

    #[test]
    fn rejects_runtime_aliases_overlaps_and_unsafe_permissions() {
        let roots = Roots::new();
        let data = roots.dir("data", 0o700);
        let runtime = roots.dir("runtime", 0o700);
        let wide = roots.dir("wide", 0o755);
        let inside = data.join("run");
        fs::create_dir(&inside).unwrap();
        fs::set_permissions(&inside, fs::Permissions::from_mode(0o700)).unwrap();
        let link = roots.0.join("link");
        symlink(&runtime, &link).unwrap();
        let addr = "127.0.0.1:32100".parse().unwrap();
        for bad in [&data, &wide, &inside, &link] {
            assert!(start(bad, &data, addr).is_err());
        }
        let evidence = roots.0.join("evidence");
        fs::write(&evidence, b"retain").unwrap();
        symlink(&evidence, runtime.join("session.json")).unwrap();
        assert!(start(&runtime, &data, addr).is_err());
        assert_eq!(fs::read(&evidence).unwrap(), b"retain");
    }
}
