use crate::{
    boundary,
    cli::{ApiLimits, PathBase},
    console::ConsoleAssets,
    gateway::GatewayDirectory,
    session,
};
use rowvane_core::{Error, Result};
use serde::Serialize;
use std::{
    fs::File,
    io::{self, Write},
    net::SocketAddr,
    os::fd::{AsRawFd, FromRawFd},
    path::{Path, PathBuf},
};

pub(crate) const MAX_CONFIG_BYTES: usize = 32 * 1024;

#[derive(Serialize)]
struct Configuration<'a> {
    path_base: PathBase,
    data_dir: &'a Path,
    runtime_dir: &'a Path,
    bind: SocketAddr,
    #[serde(skip_serializing_if = "Option::is_none")]
    gateway_dir: Option<&'a Path>,
    #[serde(skip_serializing_if = "Option::is_none")]
    console_dir: Option<&'a Path>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_file: Option<&'a Path>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limits: Option<&'a ApiLimits>,
}

pub(crate) struct StartupConfig {
    body: Vec<u8>,
    console: Option<GatewayDirectory>,
    gateway: bool,
}

impl StartupConfig {
    pub(crate) fn new(
        bind: SocketAddr,
        gateway: bool,
        console: Option<&Path>,
        key_file: Option<&Path>,
        limits: Option<&ApiLimits>,
    ) -> Result<Self> {
        let bind = boundary::loopback(bind)
            .map_err(|_| Error::new("BIND_NON_LOOPBACK", "choose a numeric loopback address"))?;
        let console = console
            .map(GatewayDirectory::open)
            .transpose()
            .map_err(|_| invalid_console())?;
        let config = Configuration {
            path_base: PathBase::ConfigDirectory,
            data_dir: Path::new("engine"),
            runtime_dir: Path::new("runtime"),
            bind,
            gateway_dir: gateway.then_some(Path::new("gateway")),
            console_dir: console.as_ref().map(|directory| directory.path.as_path()),
            key_file,
            limits,
        };
        let body = serde_json::to_vec_pretty(&config).map_err(|_| invalid_config_path())?;
        if body.len() >= MAX_CONFIG_BYTES {
            return Err(Error::new(
                "WORKSPACE_CONFIG",
                "the startup configuration with its trailing newline exceeds 32 KiB",
            ));
        }
        Ok(Self {
            body,
            console,
            gateway,
        })
    }

    pub(crate) fn install(&self, workspace: &GatewayDirectory) -> Result<()> {
        let stage_error = |_| {
            Error::new(
                "WORKSPACE_CONFIG",
                "the private runtime and startup configuration could not be synchronized",
            )
        };
        let runtime = session::private_child(workspace, c"runtime").map_err(stage_error)?;
        let engine = workspace.path.join("engine");
        if let Some(console) = &self.console {
            console.verify().map_err(|_| invalid_console())?;
            ConsoleAssets::load(&console.path, &engine, &runtime.path)
                .map_err(|_| invalid_console())?;
            if self.gateway {
                crate::transport::gateway_directory(
                    &workspace.path.join("gateway"),
                    &engine,
                    &runtime.path,
                    Some(&console.path),
                )
                .map_err(|_| invalid_console())?;
            }
        }
        write_config(workspace, &self.body).map_err(stage_error)?;
        runtime
            .verify()
            .and_then(|()| runtime.folder.sync_all())
            .map_err(stage_error)?;
        workspace
            .verify()
            .and_then(|()| workspace.folder.sync_all())
            .map_err(stage_error)
    }
}

pub(crate) fn config_path(workspace: &Path) -> Result<PathBuf> {
    let path = workspace.join("config.json");
    if path.to_str().is_none() {
        return Err(invalid_config_path());
    }
    Ok(path)
}

pub(crate) fn write_config(directory: &GatewayDirectory, body: &[u8]) -> io::Result<()> {
    let flags = libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: the live directory descriptor and fixed C string remain valid throughout openat.
    let fd = unsafe {
        libc::openat(
            directory.folder.as_raw_fd(),
            c"config.json".as_ptr(),
            flags,
            0o600 as libc::c_uint,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a newly owned file descriptor.
    let mut file = unsafe { File::from_raw_fd(fd) };
    if !session::private(&file.metadata()?, 0o600) {
        return Err(io::Error::from(io::ErrorKind::PermissionDenied));
    }
    session::require_no_extended_acl(&file)?;
    file.write_all(body)?;
    file.write_all(b"\n")?;
    file.sync_all()
}

fn invalid_console() -> Error {
    Error::new(
        "ASSETS_UNAVAILABLE",
        "select a separate complete prebuilt console",
    )
}

fn invalid_config_path() -> Error {
    Error::new(
        "WORKSPACE_CONFIG",
        "use directory paths that can be stored as UTF-8 JSON",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_startup_config_rejects_paths_that_exceed_the_loader_after_json_escaping() {
        let external = PathBuf::from(format!("/external/{}", "\u{0001}".repeat(5500)));
        let error = StartupConfig::new(
            "127.0.0.1:0".parse().unwrap(),
            true,
            None,
            Some(&external),
            None,
        )
        .err()
        .expect("escaped path must exceed the loader limit");
        assert_eq!(error.code, "WORKSPACE_CONFIG");
    }

    #[test]
    fn generated_startup_config_reserves_space_for_the_trailing_newline() {
        let generate = |path: &Path| {
            StartupConfig::new("127.0.0.1:0".parse().unwrap(), true, None, Some(path), None)
        };
        let prefix = "/external/";
        let overhead = generate(Path::new(prefix)).unwrap().body.len();
        let suffix = "a".repeat(MAX_CONFIG_BYTES - overhead - 1);
        let exact = format!("{prefix}{suffix}");
        assert_eq!(
            generate(Path::new(&exact)).unwrap().body.len() + 1,
            MAX_CONFIG_BYTES
        );
        let over = format!("{exact}a");
        assert!(generate(Path::new(&over)).is_err());
    }
}
