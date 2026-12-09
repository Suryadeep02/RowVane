use crate::{
    boundary, cli::ServeConfig, console::ConsoleAssets, gateway, keyfile, session, transport,
};
use rowvane_core::storage::{NativePreflight, inspect_native_preflight};
use serde_json::{Value, json};
use std::{env::consts, io, net::SocketAddr};

#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
mod linux_mount;
pub(crate) mod live;

fn check(code: &'static str, remedy: &'static str) -> Value {
    json!({"code": code, "remedy": remedy})
}

fn ok() -> Value {
    json!({"code": "OK"})
}

fn permissions() -> Value {
    let remedy = if cfg!(target_os = "macos") {
        "select writable owner-only directories and private regular files without symbolic links or extended ACLs"
    } else {
        "select writable owner-only directories and private regular files without symbolic links"
    };
    check("PERMISSIONS", remedy)
}

fn platform_check(config: &ServeConfig) -> Value {
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        linux_platform_report(linux_mount::assess(config))
    }
    #[cfg(not(all(target_os = "linux", target_arch = "aarch64")))]
    {
        let _ = config;
        other_platform_report()
    }
}

#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
fn linux_platform_report(details: linux_mount::Assessment) -> Value {
    let mut report = if details.reason == linux_mount::Reason::Qualified {
        ok()
    } else {
        check("PLATFORM_UNTESTED", details.reason.remedy())
    };
    report["details"] = json!(details);
    report
}

#[cfg(not(all(target_os = "linux", target_arch = "aarch64")))]
fn other_platform_report() -> Value {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        return ok();
    }
    let mut report = check(
        "PLATFORM_UNTESTED",
        "use Apple Silicon macOS or the qualified ARM64 Linux ext4 configuration",
    );
    if cfg!(target_os = "linux") {
        report["details"] =
            json!({"architecture":consts::ARCH,"reason":"unsupported_architecture"});
    }
    report
}

fn io_check(result: io::Result<()>, remedy: &'static str) -> Value {
    match result {
        Ok(()) => ok(),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            check("LOCK_HELD", "stop the owning process and rerun doctor")
        }
        Err(error)
            if error.kind() == io::ErrorKind::PermissionDenied
                || error.raw_os_error() == Some(libc::ELOOP) =>
        {
            permissions()
        }
        Err(_) => check("DIRECTORY_UNAVAILABLE", remedy),
    }
}

fn require_writable_directory(directory: &std::fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: the borrowed descriptor identifies a live directory and "." is NUL-terminated.
    if unsafe {
        libc::faccessat(
            directory.as_raw_fd(),
            c".".as_ptr(),
            libc::W_OK | libc::X_OK,
            libc::AT_EACCESS,
        )
    } == 0
    {
        Ok(())
    } else {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    }
}

fn engine_failure(error: rowvane_core::Error) -> Value {
    match error.code.as_str() {
        "DATA_DIRECTORY_LOCKED" => check("LOCK_HELD", "stop the engine and rerun doctor"),
        "INSECURE_PERMISSIONS" | "SYMLINK_REJECTED" => permissions(),
        "UNSUPPORTED_STORAGE_FORMAT" | "UNSUPPORTED_SEMANTICS" | "UNSUPPORTED_CHECKPOINT" => check(
            "VERSION_UNSUPPORTED",
            "preserve the workspace and use a compatible RowVane release",
        ),
        "INCOMPLETE_INITIALIZATION" => check(
            "NOT_INITIALIZED",
            "preserve the selected directory and initialize a fresh directory or use a verified restore",
        ),
        "RECOVERY_RESOURCE_INCOMPATIBLE" => check(
            "RECOVERY_BUDGET",
            "review the configured recovery staging budget before reopening",
        ),
        _ => check(
            "STORAGE_UNAVAILABLE",
            "preserve the workspace and verify a backup before attempting recovery",
        ),
    }
}

fn gateway_failure(error: rowvane_core::Error) -> Value {
    match error.code.as_str() {
        "GATEWAY_IN_USE" => check("LOCK_HELD", "stop the owning process and rerun doctor"),
        "GATEWAY_STORAGE" => permissions(),
        "GATEWAY_LEDGER_MISSING" => check(
            "GATEWAY_LEDGER_MISSING",
            "preserve the ledger files and select the matching workspace or a verified restore",
        ),
        "GATEWAY_RESTORE_GUARD" => check(
            "GATEWAY_RESTORE_GUARD",
            "preserve the guard and select its paired restored engine and gateway",
        ),
        _ => check(
            "DIRECTORY_UNAVAILABLE",
            "select an existing gateway directory",
        ),
    }
}

async fn bind_check(bind: SocketAddr) -> Value {
    if boundary::loopback(bind).is_err() {
        return check("BIND_NON_LOOPBACK", "choose a numeric loopback address");
    }
    match tokio::net::TcpListener::bind(bind).await {
        Ok(_) => ok(),
        Err(error) if error.kind() == io::ErrorKind::AddrInUse => check(
            "BIND_OCCUPIED",
            "stop the listener or choose another loopback port",
        ),
        Err(_) => check(
            "BIND_UNAVAILABLE",
            "choose an available loopback address and port",
        ),
    }
}

fn disk_check(available: u64, reserve: u64) -> Value {
    let (code, remedy) = if available < reserve {
        (
            "DISK_RESERVE_LOW",
            Some("free space on the engine volume while preserving workspace files and backups"),
        )
    } else {
        ("OK", None)
    };
    json!({
        "code": code,
        "remedy": remedy,
        "available_bytes": available.to_string(),
        "reserve_bytes": reserve.to_string(),
        "basis": "current stored checkpoint plus largest frame, subject to the minimum reserve",
    })
}

fn key_check(config: &ServeConfig, encrypted: bool) -> Value {
    match (&config.key_file, encrypted) {
        (None, false) => json!({"code": "NOT_CONFIGURED"}),
        (None, true) => check(
            "KEY_CONFIGURATION_REQUIRED",
            "configure the external recovery key file",
        ),
        (Some(_), false) => check(
            "KEY_NOT_EXPECTED",
            "use the configuration that belongs to this workspace",
        ),
        (Some(_), true) if config.limits.store_options().group_commit => check(
            "VERSION_UNSUPPORTED",
            "disable group commit for encrypted storage",
        ),
        (Some(path), true) => {
            if keyfile::preflight(path, &config.data_dir).is_ok() {
                check(
                    "UNLOCK_REQUIRED",
                    "unlock the workspace normally at startup",
                )
            } else {
                check(
                    "PERMISSIONS",
                    "select the owner-only recovery key file outside the engine directory",
                )
            }
        }
    }
}

pub(crate) async fn diagnose(config: &ServeConfig) -> (bool, Value) {
    let data = &config.data_dir;
    let runtime = &config.runtime_dir;
    let platform = platform_check(config);
    let sqlite_compatible = rusqlite::version_number() >= gateway::MIN_SQLITE_VERSION;
    let sqlite = if sqlite_compatible {
        ok()
    } else {
        check(
            "VERSION_UNSUPPORTED",
            "use the package with the supported bundled SQLite",
        )
    };
    let bind = bind_check(config.bind).await;
    let runtime_check = io_check(
        session::preflight(runtime, data).and_then(|()| {
            require_writable_directory(&gateway::GatewayDirectory::open(runtime)?.folder)
        }),
        "create a separate owner-only runtime directory before startup",
    );
    let data_check = io_check(
        gateway::GatewayDirectory::open(data).and_then(|directory| {
            if !session::private(&directory.folder.metadata()?, 0o700) {
                return Err(io::Error::from(io::ErrorKind::PermissionDenied));
            }
            session::require_no_extended_acl(&directory.folder)?;
            require_writable_directory(&directory.folder)
        }),
        "select the existing initialized engine directory",
    );
    let gateway_dir = config
        .gateway_dir
        .as_deref()
        .map(|gateway| {
            transport::gateway_directory(gateway, data, runtime, config.console_dir.as_deref())
        })
        .transpose();
    let restore_marker = match &gateway_dir {
        Ok(gateway) if data_check["code"] == "OK" => {
            Some(gateway::workspace_restore_marker(data, gateway.as_ref()))
        }
        _ => None,
    };
    let protected = restore_marker
        .as_ref()
        .and_then(|result| result.as_ref().ok().map(Option::is_some));
    let gateway_check = match &gateway_dir {
        Ok(Some(directory)) => match gateway::preflight_directory(directory, protected) {
            Ok(()) => io_check(
                require_writable_directory(&directory.folder),
                "select a separate owner-only gateway directory",
            ),
            Err(error) => gateway_failure(error),
        },
        Ok(None) => json!({"code": "NOT_CONFIGURED"}),
        Err(error) => io_check(
            Err(io::Error::from(error.kind())),
            "select an existing gateway directory separate from the engine, runtime and console",
        ),
    };
    let restore = match restore_marker {
        Some(Ok(_)) => ok(),
        Some(Err(_)) => check(
            "RESTORE_PAIR_UNAVAILABLE",
            "preserve both directories and select the matching restored engine and gateway",
        ),
        None => json!({"code": "NOT_CHECKED"}),
    };
    let assets = match config.console_dir.as_deref() {
        Some(dir) if ConsoleAssets::load(dir, data, runtime).is_ok() => ok(),
        Some(_) => check(
            "ASSETS_UNAVAILABLE",
            "select a separate complete prebuilt console with index.html, rowvane.js and rowvane.css",
        ),
        None => json!({"code": "NOT_CONFIGURED"}),
    };
    let (engine, key, disk, storage) = if data_check["code"] == "OK" {
        match inspect_native_preflight(data, &config.limits.store_options()) {
            Ok(metadata) => observed_engine(config, metadata),
            Err(error) => (
                engine_failure(error),
                json!({"code": "NOT_CHECKED"}),
                json!({"code": "NOT_CHECKED"}),
                Value::Null,
            ),
        }
    } else {
        (
            data_check,
            json!({"code": "NOT_CHECKED"}),
            json!({"code": "NOT_CHECKED"}),
            Value::Null,
        )
    };
    let checks = json!({
        "platform": platform, "sqlite": sqlite, "bind": bind,
        "runtime": runtime_check, "gateway": gateway_check, "restore": restore,
        "engine": engine, "key": key, "assets": assets, "disk": disk,
    });
    let ready = checks
        .as_object()
        .expect("check map")
        .values()
        .all(|result| {
            matches!(
                result["code"].as_str(),
                Some("OK" | "NOT_CONFIGURED" | "NOT_CHECKED" | "UNLOCK_REQUIRED")
            )
        });
    (
        ready,
        json!({
            "ok": ready,
            "platform": {"os": consts::OS, "architecture": consts::ARCH},
            "versions": {
                "rowvane": env!("CARGO_PKG_VERSION"),
                "api_major": 1,
                "sqlite": rusqlite::version(),
                "storage": storage,
            },
            "checks": checks,
        }),
    )
}

fn observed_engine(
    config: &ServeConfig,
    metadata: NativePreflight,
) -> (Value, Value, Value, Value) {
    let engine = json!({
        "code": "OK",
        "authentication": if metadata.encrypted { "pending_unlock" } else { "unprotected" },
        "reconciliation_required": metadata.reconciliation_required,
        "scope": "metadata and existing locks",
    });
    let key = key_check(config, metadata.encrypted);
    let disk = match metadata.available_bytes {
        Ok(bytes) => disk_check(bytes, metadata.reserve_bytes),
        Err(_) => check("DISK_UNAVAILABLE", "verify access to the engine filesystem"),
    };
    let storage = json!({
        "identity_format": metadata.identity_format,
        "manifest_format": metadata.manifest_format,
        "wal_format": metadata.wal_format,
        "semantic_version": metadata.semantic_version,
    });
    (engine, key, disk, storage)
}

#[cfg(test)]
mod tests {
    use super::disk_check;

    #[test]
    fn one_byte_below_the_advisory_reserve_is_reported_separately_from_a_full_reserve() {
        let reserve = 134_217_728;
        assert_eq!(disk_check(reserve - 1, reserve)["code"], "DISK_RESERVE_LOW");
        assert_eq!(disk_check(reserve, reserve)["code"], "OK");
    }
}
