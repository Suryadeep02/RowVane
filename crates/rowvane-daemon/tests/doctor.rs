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
    io::Write,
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
fn prepared_user_service_uses_private_portable_config_and_never_starts_the_workspace() {
    let fixture = Fixture::new();
    let workspace = "sales % \"daily\" $ \\ rows";
    let initialized = fixture.run(&[
        "init-workspace",
        "--workspace-dir",
        workspace,
        "--bind",
        "127.0.0.1:0",
    ]);
    assert!(initialized.status.success(), "{initialized:?}");
    let real_config = fixture.0.join(workspace).join("config.json");
    std::os::unix::fs::symlink(&real_config, fixture.0.join("service-alias.json")).unwrap();
    let before = fixture.snapshot();
    let args = [
        "prepare-service",
        "--config",
        "service-alias.json",
        "--format",
        "systemd-user",
    ];
    let printed = fixture.run(&args);
    assert!(printed.status.success(), "{printed:?}");
    assert!(printed.stderr.is_empty());
    let unit = std::str::from_utf8(&printed.stdout).unwrap();
    assert!(unit.starts_with("[Unit]\n"));
    assert!(unit.contains("Type=exec\n"));
    assert!(unit.contains(" serve --service-config "));
    assert!(unit.contains(r#"sales %% \"daily\" $ \\ rows/config.json"#));
    assert!(!unit.contains("service-alias.json"));
    assert!(unit.contains("Restart=on-failure\n"));
    assert!(unit.contains("UMask=0077\n"));
    assert!(unit.ends_with("WantedBy=default.target\n"));
    assert_eq!(before, fixture.snapshot());
    assert!(
        !fixture
            .0
            .join(workspace)
            .join("runtime/session.json")
            .exists()
    );

    let mut file_args = args.to_vec();
    file_args.extend(["--output", "rowvane-sales.service"]);
    let file = fixture.0.join("rowvane-sales.service");
    assert!(fixture.run(&file_args).status.success());
    assert_eq!(fs::read(&file).unwrap(), printed.stdout);
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(!fixture.run(&file_args).status.success());
    fs::remove_file(file).unwrap();
    assert_eq!(before, fixture.snapshot());
}

#[test]
fn service_preparation_checks_private_config_absolute_roles_and_loopback_without_overwriting_output()
 {
    let fixture = Fixture::new();
    assert!(
        fixture
            .run(&["init-workspace", "--workspace-dir", "orders"])
            .status
            .success()
    );
    let config = fixture.0.join("orders/config.json");
    let mut document: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    let args = [
        "prepare-service",
        "--config",
        "orders/config.json",
        "--format",
        "systemd-user",
    ];
    let destination = fixture.0.join("rowvane-orders.service");

    fn refuses(output: Output, diagnostic: &str) {
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(diagnostic), "{stderr}");
        assert!(!stderr.contains("private-doctor-fixture-"));
    }

    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    refuses(fixture.run(&args), "SERVICE_CONFIG");
    fs::set_permissions(&config, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(fixture.run(&args).status.success());
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();

    document["bind"] = json!("0.0.0.0:12345");
    fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
    let mut file_args = args.to_vec();
    file_args.extend(["--output", "rowvane-orders.service"]);
    refuses(fixture.run(&file_args), "BIND_NON_LOOPBACK");
    assert!(!destination.exists());

    document["bind"] = json!("[::1]:0");
    document.as_object_mut().unwrap().remove("path_base");
    fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
    refuses(fixture.run(&args), "path_base");
    document["data_dir"] = json!(fixture.0.join("orders/engine"));
    document["runtime_dir"] = json!(fixture.0.join("orders/runtime"));
    document["key_file"] = json!(fixture.0.join("private-secret-sentinel.key"));
    fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
    let printed = fixture.run(&args);
    assert!(printed.status.success(), "{printed:?}");
    assert!(
        !String::from_utf8(printed.stdout)
            .unwrap()
            .contains("private-secret-sentinel")
    );

    let kept = fixture.0.join("existing-file");
    fs::write(&kept, b"existing bytes").unwrap();
    std::os::unix::fs::symlink(&kept, &destination).unwrap();
    let before = fixture.snapshot();
    refuses(fixture.run(&file_args), "SERVICE_DESTINATION");
    assert_eq!(fixture.snapshot(), before);
}

#[test]
fn starting_a_prepared_service_rechecks_private_config_and_effective_paths() {
    let fixture = Fixture::new();
    let created = fixture.run(&["init-workspace", "--workspace-dir", "systemd"]);
    assert!(created.status.success(), "{created:?}");
    let config = fixture.0.join("systemd/config.json");
    let alternate = fixture.0.join("systemd/private-config.json");
    let args = ["serve", "--service-config", "systemd/config.json"];

    fn refused(fixture: &Fixture, args: &[&str], reason: &str) {
        let before = fixture.snapshot();
        let output = fixture.run(args);
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(reason), "{stderr}");
        assert!(!stderr.contains("private-doctor-fixture-"));
        assert_eq!(fixture.snapshot(), before);
    }

    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    refused(&fixture, &args, "SERVICE_CONFIG");
    refused(
        &fixture,
        &["doctor", "--service-config", "systemd/config.json"],
        "SERVICE_CONFIG",
    );
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();

    fs::rename(&config, &alternate).unwrap();
    std::os::unix::fs::symlink(&alternate, &config).unwrap();
    refused(&fixture, &args, "SERVICE_CONFIG");
    fs::remove_file(&config).unwrap();
    fs::rename(&alternate, &config).unwrap();

    let mut body: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    body["bind"] = json!("0.0.0.0:0");
    fs::write(&config, serde_json::to_vec(&body).unwrap()).unwrap();
    refused(&fixture, &args, "BIND_NON_LOOPBACK");
    body["bind"] = json!("127.0.0.1:0");
    body.as_object_mut().unwrap().remove("path_base");
    fs::write(&config, serde_json::to_vec(&body).unwrap()).unwrap();
    refused(&fixture, &args, "path_base");
    assert!(!fixture.0.join("systemd/runtime/session.json").exists());
}

#[test]
fn service_instance_fence_refuses_a_substituted_engine_before_repairing_its_wal() {
    let fixture = Fixture::new();
    let primary = fixture.run(&["init-workspace", "--workspace-dir", "primary"]);
    let substitute = fixture.run(&[
        "init-workspace",
        "--workspace-dir",
        "substitute",
        "--gateway",
        "yes",
    ]);
    assert!(primary.status.success() && substitute.status.success());
    let metadata: Value = serde_json::from_slice(&primary.stdout).unwrap();
    let expected = metadata["instance_id"].as_str().unwrap();
    let config = fixture.0.join("primary/config.json");
    let prepared = fixture.run(&[
        "prepare-service",
        "--config",
        "primary/config.json",
        "--format",
        "systemd-user",
        "--expect-instance",
        expected,
    ]);
    assert!(prepared.status.success(), "{prepared:?}");
    assert!(
        String::from_utf8(prepared.stdout)
            .unwrap()
            .contains(&format!("--expect-instance {expected}\n"))
    );

    let engine = fixture.0.join("substitute/engine");
    let ledger = fixture.0.join("substitute/gateway");
    let mut wal = OpenOptions::new()
        .append(true)
        .open(engine.join("wal/wal-00000000000000000001.log"))
        .unwrap();
    wal.write_all(b"IVMLOG01").unwrap();
    wal.sync_all().unwrap();
    drop(wal);
    let mut body: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    body["data_dir"] = json!(engine);
    body["gateway_dir"] = json!(ledger);
    fs::write(&config, serde_json::to_vec(&body).unwrap()).unwrap();

    let protected = || {
        fixture
            .snapshot()
            .into_iter()
            .filter(|(path, _)| {
                path.starts_with(&engine)
                    || path.starts_with(&ledger)
                    || path.starts_with(fixture.0.join("primary/engine"))
            })
            .collect::<BTreeMap<_, _>>()
    };
    let before = protected();
    let refused = fixture.run(&[
        "serve",
        "--service-config",
        "primary/config.json",
        "--expect-instance",
        expected,
    ]);
    assert!(!refused.status.success());
    let error = String::from_utf8(refused.stderr).unwrap();
    assert!(error.contains("WORKSPACE_INSTANCE_MISMATCH"), "{error}");
    assert!(!error.contains("private-doctor-fixture-"));
    assert_eq!(protected(), before);
    let ready = fixture.run(&[
        "status",
        "--runtime-dir",
        "primary/runtime",
        "--require-ready",
        "yes",
    ]);
    assert!(!ready.status.success());
    assert!(ready.stdout.is_empty());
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
