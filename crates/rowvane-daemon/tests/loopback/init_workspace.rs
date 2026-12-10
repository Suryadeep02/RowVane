use super::*;
use serde_json::json;
use std::{
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
};

const TABLE: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a1";
const KEY: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a2";
const VIEW: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a3";
const COUNT_VIEW: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a4";

struct ServerProcess(Child);

impl ServerProcess {
    fn start(current: &Path, config: &Path) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
                .current_dir(current)
                .args(["serve", "--config"])
                .arg(config)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    fn stop(mut self) {
        assert!(self.0.try_wait().unwrap().is_none());
        let pid = i32::try_from(self.0.id()).unwrap();
        // SAFETY: this owned child is still running and cannot have been reaped.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        assert!(self.0.wait().unwrap().success());
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|status| status.is_none()) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

async fn ready(root: &Path, runtime: &Path) -> Value {
    submit_receipt(
        run_cli(
            root,
            &[
                "status",
                "--runtime-dir",
                runtime.to_str().unwrap(),
                "--wait-ready",
                "4",
            ],
        )
        .await,
    )
}

fn endpoint(runtime: &Path) -> (SocketAddr, String) {
    let session: Value =
        serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
    let address = session["address"].as_str().unwrap().parse().unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    (address, auth)
}

async fn submit_item(root: &Path, runtime: &Path, client: &str, id: &str) -> std::process::Output {
    fs::write(
        root.join("restore-item.json"),
        json!({"mutations":[{"op":"insert","table_id":TABLE,
            "row":[{"type":"int64","value":id}]}]})
        .to_string(),
    )
    .unwrap();
    run_cli(
        root,
        &[
            "submit",
            "--runtime-dir",
            runtime.to_str().unwrap(),
            "--client-dir",
            client,
            "--request",
            "restore-item.json",
        ],
    )
    .await
}

#[tokio::test]
async fn service_config_selects_live_status_and_watchers_without_requiring_the_runtime_path() {
    let roots = Roots::new();
    let root = &roots.0;
    let alternate = root.join("independent caller");
    fs::create_dir(&alternate).unwrap();
    fs::write(
        root.join("service-catalog.json"),
        json!({
            "format_version":"1",
            "tables":[{"table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,
                "columns":[{"column_id":KEY,"name":"id","type":"int64","nullable":false}]}}],
            "views":[{"view_id":VIEW,"name":"Service items","sql":"SELECT id FROM items"}],
        })
        .to_string(),
    )
    .unwrap();
    let created = submit_receipt(
        run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "checked service",
                "--catalog-manifest",
                "service-catalog.json",
            ],
        )
        .await,
    );
    let expected = created["instance_id"].as_str().unwrap();
    let workspace = root.join("checked service");
    let config = workspace.join("config.json");
    let runtime = workspace.join("runtime");
    let conf = "../checked service/config.json";

    let unavailable = run_cli(
        &alternate,
        &[
            "status",
            "--service-config",
            conf,
            "--wait-readable",
            "1",
            "--expect-instance",
            expected,
        ],
    )
    .await;
    assert!(!unavailable.status.success() && unavailable.stdout.is_empty());
    let error = String::from_utf8(unavailable.stderr).unwrap();
    assert!(error.contains("WORKSPACE_READABLE_TIMEOUT"), "{error}");
    let daemon = ServerProcess::start(&alternate, &config);
    let observed = submit_receipt(
        run_cli(
            &alternate,
            &[
                "status",
                "--service-config",
                conf,
                "--wait-ready",
                "4",
                "--expect-instance",
                expected,
            ],
        )
        .await,
    );
    assert_eq!(observed, ready(&alternate, &runtime).await);

    fs::DirBuilder::new()
        .mode(0o700)
        .create(alternate.join("service-client"))
        .unwrap();
    let written = submit_receipt(submit_item(&alternate, &runtime, "service-client", "47").await);
    let commit = written["receipt"]["commit"].as_str().unwrap();
    let inventory = submit_receipt(
        run_cli(
            &alternate,
            &[
                "watch-workspace",
                "--service-config",
                conf,
                "--count",
                "1",
                "--expect-instance",
                expected,
                "--min-commit",
                commit,
            ],
        )
        .await,
    );
    assert_eq!(inventory["instance_id"], expected);
    assert_eq!(inventory["published_commit"], commit);
    let report = submit_receipt(
        run_cli(
            &alternate,
            &[
                "watch-view",
                "--service-config",
                conf,
                "--view",
                VIEW,
                "--preview",
                "1",
                "--count",
                "1",
                "--expect-instance",
                expected,
                "--expect-generation",
                "1",
                "--min-commit",
                commit,
            ],
        )
        .await,
    );
    let direct = submit_receipt(
        run_cli(
            &alternate,
            &[
                "watch-view",
                "--runtime-dir",
                runtime.to_str().unwrap(),
                "--view",
                VIEW,
                "--preview",
                "1",
                "--count",
                "1",
                "--expect-instance",
                expected,
                "--expect-generation",
                "1",
                "--min-commit",
                commit,
            ],
        )
        .await,
    );
    assert_eq!(report, direct);
    assert!(serde_json::to_string(&report).unwrap().contains("\"47\""));

    let wrong = "9d0051a7-acc1-45e7-ae99-4ba7ac7935a4";
    let wrong_instance = run_cli(
        &alternate,
        &[
            "status",
            "--service-config",
            conf,
            "--expect-instance",
            wrong,
        ],
    )
    .await;
    assert!(!wrong_instance.status.success() && wrong_instance.stdout.is_empty());
    assert!(
        String::from_utf8(wrong_instance.stderr)
            .unwrap()
            .contains("WORKSPACE_INSTANCE_MISMATCH")
    );
    let conflicting = run_cli(
        &alternate,
        &[
            "watch-workspace",
            "--service-config",
            "unreadable",
            "--runtime-dir",
            "elsewhere",
            "--count",
            "1",
        ],
    )
    .await;
    assert!(!conflicting.status.success() && conflicting.stdout.is_empty());
    assert!(
        String::from_utf8(conflicting.stderr)
            .unwrap()
            .contains("separately")
    );

    daemon.stop();
    let restarted = ServerProcess::start(root, &config);
    let retained = submit_receipt(
        run_cli(
            &alternate,
            &[
                "status",
                "--service-config",
                conf,
                "--wait-readable",
                "4",
                "--expect-instance",
                expected,
                "--min-commit",
                commit,
            ],
        )
        .await,
    );
    assert_eq!(retained["instance_id"], expected);
    assert_eq!(retained["published_commit"], commit);
    assert_ne!(retained["run_id"], observed["run_id"]);
    restarted.stop();
}

#[tokio::test]
async fn initialized_workspace_runs_from_an_unrelated_directory_and_keeps_its_instance() {
    let roots = Roots::new();
    let root = &roots.0;
    let target = root.join("new workspace");
    let alternate = root.join("alternate working directory");
    fs::create_dir(&alternate).unwrap();
    let output = submit_receipt(
        run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "new workspace",
                "--gateway",
                "yes",
            ],
        )
        .await,
    );
    let config = target.join("config.json");
    let runtime = target.join("runtime");
    assert_eq!(
        output["config_path"],
        config.canonicalize().unwrap().to_str().unwrap()
    );
    let original_config = fs::read(&config).unwrap();
    assert_eq!(
        config.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    for path in [
        &target,
        &runtime,
        &target.join("engine"),
        &target.join("gateway"),
    ] {
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    }
    assert_eq!(fs::read_dir(&runtime).unwrap().count(), 0);
    assert_eq!(fs::read_dir(target.join("gateway")).unwrap().count(), 0);
    let overwrite = run_cli(
        root,
        &["init-workspace", "--workspace-dir", "new workspace"],
    )
    .await;
    assert!(!overwrite.status.success() && overwrite.stdout.is_empty());
    assert_eq!(fs::read(&config).unwrap(), original_config);

    let daemon = ServerProcess::start(&alternate, &config);
    let status = ready(&alternate, &runtime).await;
    assert_eq!(status["instance_id"], output["instance_id"]);
    let (address, auth) = endpoint(&runtime);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,
                "columns":[{"column_id":KEY,"name":"id","type":"int64","nullable":false}]}
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":VIEW,"name":"Items","sql":"SELECT id FROM items",
        }),
    )
    .await;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(alternate.join("client"))
        .unwrap();
    fs::write(
        alternate.join("batch.json"),
        json!({"mutations":[{"op":"insert","table_id":TABLE,
        "row":[{"type":"int64","value":"41"}]}]})
        .to_string(),
    )
    .unwrap();
    let receipt = submit_receipt(
        run_cli(
            &alternate,
            &[
                "submit",
                "--runtime-dir",
                runtime.to_str().unwrap(),
                "--client-dir",
                "client",
                "--request",
                "batch.json",
            ],
        )
        .await,
    );
    let (code, rows) = exchange(
        address,
        &format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(rows["rows"][0]["values"][0]["value"], "41");
    daemon.stop();

    let moved = root.join("moved workspace");
    fs::rename(&target, &moved).unwrap();
    let moved_config = moved.join("config.json");
    let moved_runtime = moved.join("runtime");
    let restart = ServerProcess::start(&alternate, &moved_config);
    let status_after = ready(&alternate, &moved_runtime).await;
    assert_eq!(status_after["instance_id"], status["instance_id"]);
    assert_eq!(
        status_after["published_commit"],
        receipt["receipt"]["commit"]
    );
    assert_ne!(status_after["run_id"], status["run_id"]);
    assert_eq!(fs::read(&moved_config).unwrap(), original_config);
    assert!(status_after["delivery_gateway"].is_object());
    let (address, auth) = endpoint(&moved_runtime);
    let (code, rows) = exchange(
        address,
        &format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(rows["rows"][0]["values"][0]["value"], "41");
    assert!(!target.exists());
    restart.stop();
}

#[tokio::test]
async fn initialized_revenue_workspace_installs_the_existing_sample_tables() {
    let roots = Roots::new();
    let root = &roots.0;
    let original = submit_receipt(
        run_cli(
            root,
            &[
                "demo-init",
                "--sample",
                "revenue",
                "--data-dir",
                "legacy-sample",
            ],
        )
        .await,
    );
    let initialized = submit_receipt(
        run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "sample",
                "--sample",
                "revenue",
            ],
        )
        .await,
    );
    let workspace = root.join("sample");
    let config = workspace.join("config.json");
    let runtime = workspace.join("runtime");
    assert_eq!(initialized["sample"], "revenue");
    assert_ne!(initialized["instance_id"], original["instance_id"]);
    assert_eq!(
        initialized["published_commit"],
        original["published_commit"]
    );
    let daemon = ServerProcess::start(root, &config);
    assert_eq!(
        ready(root, &runtime).await["instance_id"],
        initialized["instance_id"]
    );
    let (address, auth) = endpoint(&runtime);
    let (code, catalog) = exchange(
        address,
        &format!("GET /api/v1/catalog HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(catalog["operations"].as_array().unwrap().len(), 2);
    assert!(catalog["views"].as_array().unwrap().is_empty());
    let fixture: Value =
        serde_json::from_str(include_str!("../../../../fixtures/revenue.json")).unwrap();
    let view = fixture["view"]["view_id"].as_str().unwrap();
    catalog_fixture_post(address, &auth, "catalog/views", fixture["view"].clone()).await;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("sample-client"))
        .unwrap();
    for (step, total) in [(0, "20000"), (1, "21500")] {
        fs::write(
            root.join("sample-batch.json"),
            json!({"mutations":fixture["batches"][step]["mutations"]}).to_string(),
        )
        .unwrap();
        let receipt = submit_receipt(
            run_cli(
                root,
                &[
                    "submit",
                    "--runtime-dir",
                    "sample/runtime",
                    "--client-dir",
                    "sample-client",
                    "--request",
                    "sample-batch.json",
                ],
            )
            .await,
        );
        let (code, snapshot) = exchange(
            address,
            &format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
        )
        .await;
        assert_eq!(code, 200);
        assert_eq!(snapshot["published_commit"], receipt["receipt"]["commit"]);
        let rows = snapshot["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        for (segment, expected) in [("Retail", total), ("Business", "20000")] {
            let row = rows
                .iter()
                .find(|row| row["values"][0]["value"] == segment)
                .unwrap();
            assert_eq!(row["values"][1]["value"], expected);
        }
    }
    daemon.stop();
}

#[tokio::test]
async fn prepared_restore_starts_guarded_after_a_move_then_accepts_writes_after_release() {
    const SOURCE: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a5";
    const SOURCE_TABLE: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a6";
    const SOURCE_KEY: &str = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a7";
    let roots = Roots::new();
    let root = &roots.0;
    for directory in ["original-client", "released-client", "elsewhere"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join(directory))
            .unwrap();
    }
    submit_receipt(
        run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "original",
                "--gateway",
                "yes",
            ],
        )
        .await,
    );
    let original = root.join("original");
    let runtime = original.join("runtime");
    let original_config = original.join("config.json");
    let mut document: Value = serde_json::from_slice(&fs::read(&original_config).unwrap()).unwrap();
    document["limits"] = json!({"max_batch_ops":7,"checkpoint_commits":"128"});
    fs::write(&original_config, document.to_string()).unwrap();
    let daemon = ServerProcess::start(root, &original_config);
    let status = ready(root, &runtime).await;
    let (address, auth) = endpoint(&runtime);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,"columns":[
                {"column_id":KEY,"name":"id","type":"int64","nullable":false}
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":VIEW,"name":"Items","sql":"SELECT id FROM items",
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":COUNT_VIEW,"name":"Item count","sql":"SELECT COUNT(*) AS n FROM items",
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":SOURCE_TABLE,"definition":{"name":"source_items","primary_key_column_id":SOURCE_KEY,"columns":[
            {"column_id":SOURCE_KEY,"name":"id","type":"int64","nullable":false}]},
    })).await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":SOURCE,"definition":{"table_id":SOURCE_TABLE,"mode":"versioned","partitions":1},
    })).await;
    catalog_fixture_post(address, &auth, "source-batches", json!({
        "source_id":SOURCE,"epoch":"1","partition":0,"offset":"1","events":[{"revision":"1","change":{
            "op":"upsert","row":[{"type":"int64","value":"23"}]
        }}],
    })).await;
    let first = submit_receipt(submit_item(root, &runtime, "original-client", "41").await);
    daemon.stop();

    submit_receipt(
        run_cli(
            root,
            &[
                "backup-workspace",
                "--data-dir",
                "original/engine",
                "--gateway-dir",
                "original/gateway",
                "--package",
                "paired-backup",
            ],
        )
        .await,
    );
    let legacy = submit_receipt(
        run_cli(
            root,
            &[
                "restore-workspace",
                "--package",
                "paired-backup",
                "--workspace-dir",
                "legacy",
            ],
        )
        .await,
    );
    let prepared = submit_receipt(
        run_cli(
            root,
            &[
                "restore-workspace",
                "--package",
                "paired-backup",
                "--workspace-dir",
                "prepared",
                "--prepare-startup",
                "yes",
                "--config",
                "original/config.json",
            ],
        )
        .await,
    );
    let prepared_root = root.join("prepared");
    let config = prepared_root.join("config.json");
    assert_eq!(
        prepared["config_path"],
        config.canonicalize().unwrap().to_str().unwrap()
    );
    assert_eq!(
        config.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        prepared_root
            .join("runtime")
            .metadata()
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(
        fs::read_dir(prepared_root.join("runtime")).unwrap().count(),
        0
    );
    assert_eq!(
        fs::read(prepared_root.join("WORKSPACE_RESTORE")).unwrap(),
        fs::read(root.join("legacy/WORKSPACE_RESTORE")).unwrap()
    );
    assert!(legacy.get("config_path").is_none());
    assert!(!root.join("legacy/config.json").exists());
    assert!(!root.join("legacy/runtime").exists());
    let config_bytes = fs::read(&config).unwrap();
    let config_body: Value = serde_json::from_slice(&config_bytes).unwrap();
    assert_eq!(config_body["path_base"], "config_directory");
    assert_eq!(config_body["data_dir"], "engine");
    assert_eq!(config_body["runtime_dir"], "runtime");
    assert_eq!(config_body["gateway_dir"], "gateway");
    assert_eq!(config_body["limits"]["max_batch_ops"], 7);
    assert_eq!(config_body["limits"]["checkpoint_commits"], "128");

    let existing = run_cli(
        root,
        &[
            "restore-workspace",
            "--package",
            "paired-backup",
            "--workspace-dir",
            "prepared",
            "--prepare-startup",
            "yes",
        ],
    )
    .await;
    assert!(!existing.status.success() && existing.stdout.is_empty());
    assert_eq!(fs::read(&config).unwrap(), config_bytes);

    fs::create_dir(root.join("incomplete-assets")).unwrap();
    let incomplete = run_cli(
        root,
        &[
            "restore-workspace",
            "--package",
            "paired-backup",
            "--workspace-dir",
            "incomplete",
            "--prepare-startup",
            "yes",
            "--console-dir",
            "incomplete-assets",
        ],
    )
    .await;
    assert!(!incomplete.status.success() && incomplete.stdout.is_empty());
    assert!(String::from_utf8_lossy(&incomplete.stderr).contains("ASSETS_UNAVAILABLE"));
    assert!(root.join("incomplete/WORKSPACE_RESTORE_PENDING").is_file());
    assert!(!root.join("incomplete/WORKSPACE_RESTORE").exists());
    assert!(!root.join("incomplete/config.json").exists());
    let blocked_start = run_cli(
        root,
        &[
            "serve",
            "--data-dir",
            "incomplete/engine",
            "--runtime-dir",
            "incomplete/runtime",
            "--gateway-dir",
            "incomplete/gateway",
            "--bind",
            "127.0.0.1:0",
        ],
    )
    .await;
    assert!(!blocked_start.status.success() && blocked_start.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&blocked_start.stderr)
            .contains("paired workspace restore is incomplete")
    );
    assert!(!root.join("incomplete/runtime/session.json").exists());

    let moved = root.join("moved");
    fs::rename(&prepared_root, &moved).unwrap();
    let runtime = moved.join("runtime");
    let config = moved.join("config.json");
    let cwd = root.join("elsewhere");
    let guarded = ServerProcess::start(&cwd, &config);
    let instance = status["instance_id"].as_str().unwrap();
    let minimum = first["receipt"]["commit"].as_str().unwrap();
    let observe = [
        "status",
        "--runtime-dir",
        runtime.to_str().unwrap(),
        "--wait-readable",
        "5",
        "--expect-instance",
        instance,
        "--min-commit",
        minimum,
    ];
    let read_status = submit_receipt(run_cli(&cwd, &observe).await);
    assert_eq!(read_status["lifecycle"], "reconciliation_required");
    assert_eq!(read_status["published_commit"], first["receipt"]["commit"]);
    assert_eq!(read_status["instance_id"], status["instance_id"]);
    assert_eq!(read_status["limits"]["max_batch_ops"], "7");
    assert_eq!(read_status["readable"], true);
    assert_eq!(read_status["ready"], false);
    assert!(
        read_status["usage"]["estimated_state_bytes"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    assert!(
        read_status["usage"]["active_wal_bytes"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let write_wait = run_cli(
        &cwd,
        &[
            "status",
            "--runtime-dir",
            runtime.to_str().unwrap(),
            "--wait-ready",
            "5",
        ],
    )
    .await;
    assert!(!write_wait.status.success() && write_wait.stdout.is_empty());
    assert!(String::from_utf8_lossy(&write_wait.stderr).contains("WORKSPACE_NOT_READY"));
    let (address, auth) = endpoint(&runtime);
    let (code, snapshot) = exchange(
        address,
        &format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(snapshot["rows"][0]["values"][0]["value"], "41");
    let runtime_path = runtime.to_str().unwrap();
    let dependency = submit_receipt(
        run_cli(
            &cwd,
            &[
                "describe-view",
                "--runtime-dir",
                runtime_path,
                "--view",
                VIEW,
            ],
        )
        .await,
    );
    assert_eq!(dependency["published_commit"], minimum);
    assert_eq!(dependency["instance_id"], instance);
    assert_eq!(dependency["view"]["generation"], "1");
    let dependent_table = dependency["tables"][0]["table_id"].as_str().unwrap();
    let dependents = submit_receipt(
        run_cli(
            &cwd,
            &[
                "describe-table",
                "--runtime-dir",
                runtime_path,
                "--table",
                dependent_table,
            ],
        )
        .await,
    );
    assert_eq!(dependents["published_commit"], minimum);
    assert_eq!(dependents["table"], dependency["tables"][0]);
    assert!(
        dependents["views"]
            .as_array()
            .unwrap()
            .contains(&dependency["view"])
    );
    let pair_request = cwd.join("pair-request.json");
    fs::write(
        &pair_request,
        json!({"format_version":"1","views":[
            {"view_id":VIEW,"generation":"1"},{"view_id":COUNT_VIEW,"generation":"1"},
        ]})
        .to_string(),
    )
    .unwrap();
    let config_arg = "../moved/config.json";
    let inventory =
        submit_receipt(run_cli(&cwd, &["list-sources", "--runtime-dir", runtime_path]).await);
    assert_eq!(inventory["lineage"]["kind"], "guarded");
    for (input, offset) in [("ready-source.json", "1"), ("pending-source.json", "2")] {
        fs::write(
            cwd.join(input),
            json!({"format_version":"1","instance_id":instance,"lineage":inventory["lineage"],
                "positions":[{"source_id":SOURCE,"epoch":"1","partition":0,"min_offset":offset}],
            })
            .to_string(),
        )
        .unwrap();
    }
    let progress = submit_receipt(
        run_cli(
            &cwd,
            &[
                "check-source-progress",
                "--service-config",
                config_arg,
                "--requirements",
                "ready-source.json",
            ],
        )
        .await,
    );
    let direct = submit_receipt(
        run_cli(
            &cwd,
            &[
                "check-source-progress",
                "--runtime-dir",
                runtime_path,
                "--requirements",
                "ready-source.json",
            ],
        )
        .await,
    );
    assert_eq!(progress, direct);
    assert_eq!(progress["status"], "ready");
    assert_eq!(progress["published_commit"], minimum);
    let missing = run_cli(
        &cwd,
        &[
            "wait-source",
            "--service-config",
            config_arg,
            "--requirements",
            "pending-source.json",
            "--timeout",
            "1",
            "--output",
            "pending-proof.json",
        ],
    )
    .await;
    assert!(!missing.status.success() && missing.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("SOURCE_WAIT_TIMEOUT"));
    assert!(!cwd.join("pending-proof.json").exists());
    let waiting = run_cli(
        &cwd,
        &[
            "export-live-results",
            "--service-config",
            config_arg,
            "--view",
            VIEW,
            "--name",
            "pending.ndjson",
            "--wait-for",
            "pending-source.json",
            "--timeout",
            "1",
        ],
    )
    .await;
    assert!(!waiting.status.success() && waiting.stdout.is_empty());
    assert!(String::from_utf8_lossy(&waiting.stderr).contains("SOURCE_WAIT_TIMEOUT"));
    assert!(!runtime.join("exports/pending.ndjson").exists());
    assert!(
        !runtime
            .join("exports/pending.ndjson.manifest.json")
            .exists()
    );
    let proof = submit_receipt(
        run_cli(
            &cwd,
            &[
                "wait-source",
                "--service-config",
                config_arg,
                "--requirements",
                "ready-source.json",
                "--timeout",
                "3",
                "--output",
                "ready-proof.json",
            ],
        )
        .await,
    );
    assert_eq!(proof["lineage"], inventory["lineage"]);
    assert_eq!(proof["published_commit"], minimum);
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(cwd.join("ready-proof.json")).unwrap()).unwrap(),
        proof
    );
    let watch = run_cli(
        &cwd,
        &[
            "watch-view",
            "--runtime-dir",
            runtime_path,
            "--view",
            VIEW,
            "--count",
            "1",
            "--preview",
            "1",
            "--wait-readable",
            "5",
            "--expect-instance",
            instance,
            "--min-commit",
            minimum,
        ],
    )
    .await;
    let export = run_cli(
        &cwd,
        &[
            "export-live-results",
            "--service-config",
            config_arg,
            "--view",
            VIEW,
            "--name",
            "guarded.ndjson",
            "--expect-instance",
            instance,
            "--min-commit",
            minimum,
            "--expect-generation",
            "1",
            "--wait-for",
            "ready-source.json",
            "--timeout",
            "3",
        ],
    )
    .await;
    let pair = run_cli(
        &cwd,
        &[
            "export-live-report-pair",
            "--service-config",
            config_arg,
            "--request",
            "pair-request.json",
            "--name",
            "guarded-pair",
            "--expect-instance",
            instance,
            "--min-commit",
            minimum,
            "--after",
            "ready-proof.json",
        ],
    )
    .await;
    assert!(
        watch.status.success() && export.status.success() && pair.status.success(),
        "watch: {} export: {} pair: {}",
        String::from_utf8_lossy(&watch.stderr),
        String::from_utf8_lossy(&export.stderr),
        String::from_utf8_lossy(&pair.stderr),
    );
    let watched = submit_receipt(watch);
    assert_eq!(watched["published_commit"], minimum);
    assert_eq!(watched["rows"][0]["values"][0]["value"], "41");
    let exported = submit_receipt(export);
    assert_eq!(exported["published_commit"], minimum);
    assert_eq!(exported["instance_id"], instance);
    let paired = submit_receipt(pair);
    assert_eq!(paired["published_commit"], minimum);
    assert_eq!(paired["instance_id"], instance);
    assert!(runtime.join("exports/guarded.ndjson").is_file());
    assert!(runtime.join("exports/guarded-pair/complete.json").is_file());
    let exports = runtime.join("exports");
    let verified = submit_receipt(
        run_cli(
            &cwd,
            &[
                "verify-report-pair",
                "--input",
                exports.join("guarded-pair").to_str().unwrap(),
                "--expect-request",
                "pair-request.json",
            ],
        )
        .await,
    );
    assert_eq!(verified["published_commit"], minimum);
    assert_eq!(verified["instance_id"], instance);
    let exported_before = fs::read(exports.join("guarded.ndjson")).unwrap();
    let pair_before = fs::read(exports.join("guarded-pair/complete.json")).unwrap();
    let too_new = (minimum.parse::<u64>().unwrap() + 1).to_string();
    for (flag, value, error) in [
        (
            "--min-commit",
            too_new.as_str(),
            "WORKSPACE_COMMIT_BEFORE_MINIMUM",
        ),
        (
            "--expect-instance",
            "3ea31a83-fd76-4a67-b1c2-1b3a871813a6",
            "WORKSPACE_INSTANCE_MISMATCH",
        ),
    ] {
        let single = run_cli(
            &cwd,
            &[
                "export-live-results",
                "--runtime-dir",
                runtime_path,
                "--view",
                VIEW,
                "--name",
                "refused.ndjson",
                flag,
                value,
            ],
        )
        .await;
        let pair = run_cli(
            &cwd,
            &[
                "export-live-report-pair",
                "--runtime-dir",
                runtime_path,
                "--request",
                pair_request.to_str().unwrap(),
                "--name",
                "refused-pair",
                flag,
                value,
            ],
        )
        .await;
        for output in [single, pair] {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success() && output.stdout.is_empty() && stderr.contains(error),
                "{stderr}"
            );
        }
    }
    assert_eq!(fs::read_dir(&exports).unwrap().count(), 3);
    assert_eq!(
        fs::read(exports.join("guarded.ndjson")).unwrap(),
        exported_before
    );
    assert_eq!(
        fs::read(exports.join("guarded-pair/complete.json")).unwrap(),
        pair_before
    );
    let blocked = submit_item(root, &runtime, "released-client", "42").await;
    assert!(!blocked.status.success() && blocked.stdout.is_empty());
    assert_eq!(
        submit_receipt(run_cli(&cwd, &observe).await)["published_commit"],
        first["receipt"]["commit"]
    );
    guarded.stop();

    submit_receipt(
        run_cli(
            root,
            &[
                "prepare-workspace-decisions",
                "--workspace-dir",
                "moved",
                "--config",
                "moved/config.json",
                "--output",
                "decisions.json",
            ],
        )
        .await,
    );
    let decision = submit_receipt(
        run_cli(
            root,
            &[
                "record-workspace-decisions",
                "--workspace-dir",
                "moved",
                "--config",
                "moved/config.json",
                "--decisions",
                "decisions.json",
            ],
        )
        .await,
    );
    submit_receipt(
        run_cli(
            root,
            &[
                "release-workspace",
                "--workspace-dir",
                "moved",
                "--config",
                "moved/config.json",
                "--receipt-sha256",
                decision["receipt_sha256"].as_str().unwrap(),
            ],
        )
        .await,
    );
    let released = ServerProcess::start(&cwd, &config);
    let released_status = ready(&cwd, &runtime).await;
    assert_eq!(released_status["instance_id"], status["instance_id"]);
    assert_ne!(released_status["run_id"], read_status["run_id"]);
    let second = submit_receipt(submit_item(root, &runtime, "released-client", "42").await);
    let (address, auth) = endpoint(&runtime);
    let (code, snapshot) = exchange(
        address,
        &format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(snapshot["published_commit"], second["receipt"]["commit"]);
    assert_eq!(snapshot["rows"][0]["values"][0]["value"], "41");
    assert_eq!(snapshot["rows"][1]["values"][0]["value"], "42");
    assert_eq!(fs::read(&config).unwrap(), config_bytes);
    assert!(!prepared_root.exists());
    released.stop();
}

#[tokio::test]
async fn workspace_initialization_keeps_existing_targets_and_cleans_failed_stages() {
    use std::os::unix::fs::symlink;

    let roots = Roots::new();
    let root = &roots.0;
    let existing = root.join("existing");
    fs::create_dir(&existing).unwrap();
    symlink(&existing, root.join("link")).unwrap();
    fs::write(root.join("file"), b"existing file").unwrap();
    for target in ["existing", "link", "file"] {
        let result = run_cli(root, &["init-workspace", "--workspace-dir", target]).await;
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("WORKSPACE_DESTINATION"));
    }
    assert!(
        root.join("link")
            .symlink_metadata()
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read(root.join("file")).unwrap(), b"existing file");
    assert_eq!(fs::read_dir(&existing).unwrap().count(), 0);

    fs::create_dir(root.join("incomplete-assets")).unwrap();
    fs::write(
        root.join("incomplete-assets/index.html"),
        b"<p>Workspace</p>",
    )
    .unwrap();
    for (extra, refused) in [
        (["--console-dir", "incomplete-assets"], "ASSETS_UNAVAILABLE"),
        (["--bind", "0.0.0.0:0"], "BIND_NON_LOOPBACK"),
    ] {
        let result = run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "failed",
                extra[0],
                extra[1],
            ],
        )
        .await;
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains(refused));
        assert!(!root.join("failed").exists());
        assert!(!fs::read_dir(root).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .starts_with(".rowvane-workspace-")
        }));
    }

    let shared = root.join("shared");
    fs::create_dir(&shared).unwrap();
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o777)).unwrap();
    let result = run_cli(
        root,
        &["init-workspace", "--workspace-dir", "shared/unsafe"],
    )
    .await;
    assert!(!result.status.success() && result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("WORKSPACE_PARENT_UNSAFE"));
    assert_eq!(fs::read_dir(&shared).unwrap().count(), 0);

    fs::set_permissions(&shared, fs::Permissions::from_mode(0o1777)).unwrap();
    submit_receipt(
        run_cli(
            root,
            &["init-workspace", "--workspace-dir", "shared/sticky"],
        )
        .await,
    );
    assert!(shared.join("sticky/config.json").is_file());
}

#[tokio::test]
async fn workspace_initialization_accepts_an_alias_to_a_trusted_parent() {
    use std::os::unix::fs::symlink;

    let roots = Roots::new();
    let root = &roots.0;
    let parent = root.join("temporary");
    fs::create_dir(&parent).unwrap();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o1777)).unwrap();
    symlink(&parent, root.join("alias")).unwrap();

    let receipt = submit_receipt(
        run_cli(
            root,
            &["init-workspace", "--workspace-dir", "alias/workspace"],
        )
        .await,
    );
    let workspace = parent.join("workspace").canonicalize().unwrap();
    let config = workspace.join("config.json");
    assert_eq!(receipt["config_path"], config.to_str().unwrap());
    let body: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
    assert_eq!(body["path_base"], "config_directory");
    assert_eq!(body["data_dir"], "engine");
    assert_eq!(body["runtime_dir"], "runtime");
}

#[tokio::test]
async fn initialized_workspace_serves_optional_assets_and_uses_no_gateway_by_default() {
    let roots = Roots::new();
    let root = &roots.0;
    let assets = root.join("assets");
    fs::create_dir(&assets).unwrap();
    for (name, body) in [
        ("index.html", "<p>Workspace test</p>"),
        ("rowvane.js", "function ready() {}"),
        ("rowvane.css", "body { color: black; }"),
    ] {
        fs::write(assets.join(name), body).unwrap();
    }
    submit_receipt(
        run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "workspace",
                "--console-dir",
                "assets",
            ],
        )
        .await,
    );
    let workspace = root.join("workspace");
    let runtime = workspace.join("runtime");
    let config = workspace.join("config.json");
    let document: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    assert_eq!(
        document["console_dir"],
        assets.canonicalize().unwrap().to_str().unwrap()
    );
    assert!(document.get("gateway_dir").is_none());
    assert!(!workspace.join("gateway").exists());
    let preflight = run_cli(root, &["doctor", "--config", config.to_str().unwrap()]).await;
    let diagnosis: Value = serde_json::from_slice(&preflight.stdout).unwrap();
    assert_eq!(diagnosis["checks"]["assets"]["code"], "OK");
    assert_eq!(diagnosis["checks"]["gateway"]["code"], "NOT_CONFIGURED");
    assert_eq!(fs::read_dir(&runtime).unwrap().count(), 0);

    let daemon = ServerProcess::start(root, &config);
    let status = ready(root, &runtime).await;
    assert!(status.get("delivery_gateway").is_none());
    let session: Value =
        serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
    let address: SocketAddr = session["address"].as_str().unwrap().parse().unwrap();
    let (code, html) = exchange_text(
        address,
        &format!("GET / HTTP/1.1\r\nHost: {address}\r\n\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(html, fs::read_to_string(assets.join("index.html")).unwrap());
    daemon.stop();
}

#[tokio::test]
async fn initialization_from_a_live_export_keeps_catalog_ids_and_starts_with_empty_source_progress()
{
    let roots = Roots::new();
    let root = &roots.0;
    let clock = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a4";
    let source = "a00d51a7-acc1-45e7-ae99-4ba7ac7935a5";
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,
                "columns":[{"column_id":KEY,"name":"id","type":"int64","nullable":false},
                    {"column_id":clock,"name":"seen_at","type":"timestamp_utc","nullable":false}]}
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":source,"definition":{"table_id":TABLE,"mode":"versioned","partitions":1,"retention":"window_only"},
    })).await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":VIEW,"name":"Counts","sql":"SELECT TUMBLE_START(seen_at, 10, 0, 0, 20) AS bucket, COUNT(*) AS count FROM items GROUP BY TUMBLE_START(seen_at, 10, 0, 0, 20)",
    })).await;
    let batch = |offset: &str, value: &str| {
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":offset,"events":[{
                "revision":offset,"change":{"op":"upsert","row":[
                    {"type":"int64","value":"1"},{"type":"timestamp_utc","value":value},
                ]},
            }],
        })
    };
    catalog_fixture_post(address, &auth, "source-batches", batch("1", "1")).await;
    let original = submit_receipt(
        run_cli(
            root,
            &[
                "export-catalog",
                "--runtime-dir",
                "runtime",
                "--output",
                "portable.json",
            ],
        )
        .await,
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let portable: Value =
        serde_json::from_slice(&fs::read(root.join("portable.json")).unwrap()).unwrap();
    let mut late = portable.clone();
    late["views"].as_array_mut().unwrap().push(json!({
        "view_id":"a00d51a7-acc1-45e7-ae99-4ba7ac7935a6","name":"Invalid later view",
        "sql":"SELECT unknown_column FROM items",
    }));
    fs::write(root.join("late.json"), late.to_string()).unwrap();
    let failed = run_cli(
        root,
        &[
            "init-workspace",
            "--workspace-dir",
            "unpublished",
            "--catalog-manifest",
            "late.json",
        ],
    )
    .await;
    assert!(!failed.status.success() && failed.stdout.is_empty());
    assert!(!root.join("unpublished").exists());

    let created = submit_receipt(
        run_cli(
            root,
            &[
                "init-workspace",
                "--workspace-dir",
                "provisioned",
                "--catalog-manifest",
                "portable.json",
            ],
        )
        .await,
    );
    assert_ne!(created["instance_id"], original["instance_id"]);
    assert_eq!(created["published_commit"], "3");
    assert_eq!(
        created["catalog"],
        json!({"tables":1,"sources":1,"views":1})
    );
    let runtime = root.join("provisioned/runtime");
    let runtime_name = runtime.to_str().unwrap();
    assert!(!runtime.join("session.json").exists());
    let daemon = ServerProcess::start(root, &root.join("provisioned/config.json"));
    assert_eq!(
        ready(root, &runtime).await["instance_id"],
        created["instance_id"]
    );
    submit_receipt(
        run_cli(
            root,
            &[
                "export-catalog",
                "--runtime-dir",
                runtime_name,
                "--output",
                "fresh.json",
            ],
        )
        .await,
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(root.join("fresh.json")).unwrap()).unwrap(),
        portable
    );
    let status = submit_receipt(
        run_cli(
            root,
            &[
                "source-status",
                "--runtime-dir",
                runtime_name,
                "--source",
                source,
                "--partition",
                "0",
            ],
        )
        .await,
    );
    assert_eq!(status["high_water"], "0");
    let session: Value =
        serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
    let address: SocketAddr = session["address"].as_str().unwrap().parse().unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let request =
        format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(exchange(address, &request).await.1["rows"], json!([]));
    catalog_fixture_post(address, &auth, "source-batches", batch("1", "1")).await;
    catalog_fixture_post(address, &auth, "source-batches", batch("2", "11")).await;
    let (code, report) = exchange(address, &request).await;
    assert_eq!(code, 200);
    assert_eq!(report["rows"].as_array().unwrap().len(), 1);
    assert_eq!(report["rows"][0]["values"][0]["value"], "10");
    assert_eq!(report["rows"][0]["values"][1]["value"], "1");
    daemon.stop();
}
