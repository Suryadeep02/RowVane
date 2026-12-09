#![cfg(all(any(target_os = "macos", target_os = "linux"), target_arch = "aarch64"))]

use rowvane_core::{
    durable::Id,
    privacy::WorkspaceKey,
    storage::{EngineStore, StoreOptions},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    net::TcpListener,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::Arc,
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).unwrap();
        let fixture = Self(std::env::temp_dir().join(format!(
            "private-doctor-fixture-{:032x}",
            u128::from_be_bytes(nonce)
        )));
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&fixture.0)
            .unwrap();
        for directory in ["runtime", "gateway", "assets"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(fixture.0.join(directory))
                .unwrap();
        }
        for asset in ["index.html", "rowvane.js", "rowvane.css"] {
            fs::write(fixture.0.join("assets").join(asset), "synthetic asset").unwrap();
        }
        fixture
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .env_clear()
            .current_dir(&self.0)
            .stdin(Stdio::null())
            .args(args)
            .output()
            .unwrap()
    }

    fn init(&self) {
        let output = self.run(&["init", "--data-dir", "engine"]);
        assert!(output.status.success(), "{output:?}");
    }

    fn doctor(&self, bind: &str) -> Output {
        self.run(&[
            "doctor",
            "--data-dir",
            "engine",
            "--runtime-dir",
            "runtime",
            "--gateway-dir",
            "gateway",
            "--console-dir",
            "assets",
            "--bind",
            bind,
        ])
    }

    fn snapshot(&self) -> BTreeMap<PathBuf, (u32, Option<Vec<u8>>)> {
        fn visit(path: &Path, entries: &mut BTreeMap<PathBuf, (u32, Option<Vec<u8>>)>) {
            let metadata = fs::symlink_metadata(path).unwrap();
            entries.insert(
                path.to_owned(),
                (
                    metadata.permissions().mode(),
                    metadata.is_file().then(|| fs::read(path).unwrap()),
                ),
            );
            if metadata.is_dir() {
                for entry in fs::read_dir(path).unwrap() {
                    visit(&entry.unwrap().path(), entries);
                }
            }
        }
        let mut entries = BTreeMap::new();
        visit(&self.0, &mut entries);
        entries
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn result(output: Output, ok: bool) -> Value {
    assert_eq!(output.status.success(), ok, "{output:?}");
    for bytes in [&output.stdout, &output.stderr] {
        let text = std::str::from_utf8(bytes).unwrap();
        for private in ["private-doctor-fixture-", "private-secret-sentinel"] {
            assert!(!text.contains(private), "private fixture data leaked");
        }
    }
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ok"], ok);
    report
}

fn otherwise_healthy(output: Output) -> Value {
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let platform = report["checks"]["platform"]["code"].as_str().unwrap();
    if cfg!(target_os = "macos") {
        assert_eq!(platform, "OK", "{report}");
        assert!(report["checks"]["platform"]["details"].is_null());
    } else if let Ok(expected) = std::env::var("ROWVANE_DOCTOR_EXPECT_PLATFORM") {
        assert_eq!(platform, expected, "{report}");
    } else {
        assert!(matches!(platform, "OK" | "PLATFORM_UNTESTED"), "{report}");
    }
    for (name, check) in report["checks"].as_object().unwrap() {
        if name != "platform" {
            assert!(
                matches!(
                    check["code"].as_str(),
                    Some("OK" | "NOT_CONFIGURED" | "NOT_CHECKED" | "UNLOCK_REQUIRED")
                ),
                "{report}"
            );
        }
    }
    result(output, platform == "OK")
}

#[test]
fn healthy_doctor_checks_startup_inputs_without_creating_session_or_gateway_files() {
    let fixture = Fixture::new();
    fixture.init();
    let before = fixture.snapshot();
    let report = otherwise_healthy(fixture.doctor("127.0.0.1:0"));
    for check in ["bind", "runtime", "engine", "gateway", "assets", "disk"] {
        assert_eq!(report["checks"][check]["code"], "OK", "{report}");
    }
    assert_eq!(report["versions"]["api_major"], 1);
    assert_eq!(report["versions"]["storage"]["identity_format"], 1);
    assert_eq!(report["versions"]["storage"]["semantic_version"], 1);
    let disk = &report["checks"]["disk"];
    let available: u64 = disk["available_bytes"].as_str().unwrap().parse().unwrap();
    let reserve: u64 = disk["reserve_bytes"].as_str().unwrap().parse().unwrap();
    assert!(available >= reserve && reserve >= 134_217_728);
    assert_eq!(fixture.snapshot(), before);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_doctor_reports_mount_details_without_writing_the_workspace() {
    let fixture = Fixture::new();
    fixture.init();
    let before = fixture.snapshot();
    let report = otherwise_healthy(fixture.doctor("127.0.0.1:0"));
    let platform = &report["checks"]["platform"];
    let details = &platform["details"];
    assert_eq!(details["architecture"], "aarch64");
    if platform["code"] == "OK" {
        assert_eq!(details["reason"], "qualified");
        assert_eq!(details["filesystem"], "ext4");
        assert_eq!(details["mount_writable"], true);
        assert_eq!(details["filesystem_writable"], true);
    } else {
        assert_ne!(details["reason"], "qualified");
        assert!(details["reason"].is_string(), "{details}");
    }
    assert_eq!(fixture.snapshot(), before);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_doctor_identifies_a_missing_runtime_without_exposing_workspace_paths() {
    let fixture = Fixture::new();
    fixture.init();
    fs::remove_dir(fixture.0.join("runtime")).unwrap();
    let before = fixture.snapshot();
    let report = result(fixture.doctor("127.0.0.1:0"), false);
    let platform = &report["checks"]["platform"];
    assert_eq!(platform["code"], "PLATFORM_UNTESTED");
    assert_eq!(platform["details"]["architecture"], "aarch64");
    assert_eq!(platform["details"]["reason"], "directory_unavailable");
    assert_eq!(platform["details"]["role"], "runtime");
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn occupied_port_and_held_locks_remain_owned_by_the_original_process() {
    let fixture = Fixture::new();
    fixture.init();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let lock = |name| {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(fixture.0.join(name))
            .unwrap();
        file.try_lock().unwrap();
        file
    };
    let owners = [
        lock("engine/LOCK"),
        lock("runtime/session.lock"),
        lock("gateway/gateway.lock"),
    ];
    let before = fixture.snapshot();
    let blocked = result(fixture.doctor(&address), false);
    assert_eq!(blocked["checks"]["bind"]["code"], "BIND_OCCUPIED");
    for check in ["engine", "runtime", "gateway"] {
        assert_eq!(blocked["checks"][check]["code"], "LOCK_HELD", "{blocked}");
    }
    let still_blocked = result(fixture.doctor(&address), false);
    assert_eq!(still_blocked["checks"]["engine"]["code"], "LOCK_HELD");
    assert_eq!(fixture.snapshot(), before);
    drop((listener, owners));
    otherwise_healthy(fixture.doctor("127.0.0.1:0"));
}

#[test]
fn doctor_distinguishes_permissions_missing_assets_and_incompatible_format() {
    let fixture = Fixture::new();
    fixture.init();
    fs::set_permissions(fixture.0.join("runtime"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(fixture.0.join("gateway"), fs::Permissions::from_mode(0o500)).unwrap();
    fs::remove_file(fixture.0.join("assets/rowvane.css")).unwrap();
    let identity = fixture.0.join("engine/IDENTITY");
    let mut future = fs::read(&identity).unwrap();
    future[8..10].copy_from_slice(&2_u16.to_le_bytes());
    fs::write(identity, future).unwrap();
    let before = fixture.snapshot();
    let report = result(fixture.doctor("0.0.0.0:0"), false);
    assert_eq!(report["checks"]["bind"]["code"], "BIND_NON_LOOPBACK");
    assert_eq!(report["checks"]["runtime"]["code"], "PERMISSIONS");
    assert_eq!(report["checks"]["gateway"]["code"], "PERMISSIONS");
    assert_eq!(report["checks"]["assets"]["code"], "ASSETS_UNAVAILABLE");
    assert_eq!(report["checks"]["engine"]["code"], "VERSION_UNSUPPORTED");
    assert_eq!(fixture.snapshot(), before);
    fs::set_permissions(fixture.0.join("gateway"), fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn encrypted_doctor_reports_pending_authentication_without_prompting() {
    let fixture = Fixture::new();
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let id = Id::new("ac9fbc03-d4f5-424f-a7fe-a791511ee4a4").unwrap();
    drop(EngineStore::initialize(fixture.0.join("engine"), id, options).unwrap());
    let key_name = "private-secret-sentinel.key";
    let key_path = fixture.0.join(key_name);
    fs::write(&key_path, "private-secret-sentinel").unwrap();
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(
        fixture.0.join("config.json"),
        json!({
            "data_dir":"engine", "runtime_dir":"runtime", "bind":"127.0.0.1:0",
            "console_dir":"assets", "key_file":key_name,
        })
        .to_string(),
    )
    .unwrap();
    let before = fixture.snapshot();
    let report = otherwise_healthy(fixture.run(&["doctor", "--config", "config.json"]));
    assert_eq!(report["versions"]["storage"]["identity_format"], 3);
    assert_eq!(report["checks"]["key"]["code"], "UNLOCK_REQUIRED");
    assert_eq!(
        report["checks"]["engine"]["authentication"],
        "pending_unlock"
    );
    assert_eq!(fixture.snapshot(), before);
    fs::set_permissions(key_path, fs::Permissions::from_mode(0o644)).unwrap();
    let blocked = result(fixture.run(&["doctor", "--config", "config.json"]), false);
    assert_eq!(blocked["checks"]["key"]["code"], "PERMISSIONS");
    let missing_key = result(fixture.doctor("127.0.0.1:0"), false);
    assert_eq!(
        missing_key["checks"]["key"]["code"],
        "KEY_CONFIGURATION_REQUIRED"
    );
}

fn gateway_file_refusal(name: &str, code: &str) {
    let fixture = Fixture::new();
    fixture.init();
    let file = fixture.0.join("gateway").join(name);
    fs::write(&file, "synthetic retained bytes").unwrap();
    fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
    let before = fixture.snapshot();
    let report = result(fixture.doctor("127.0.0.1:0"), false);
    assert_eq!(report["checks"]["gateway"]["code"], code);
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn gateway_sidecar_without_its_database_requires_recovery() {
    gateway_file_refusal("delivery.sqlite3-wal", "GATEWAY_LEDGER_MISSING");
}

#[test]
fn gateway_restore_guard_without_a_paired_restore_requires_recovery() {
    gateway_file_refusal("RESTORE_REQUIRED", "GATEWAY_RESTORE_GUARD");
}
