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
    let session: Value =
        serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
    let address: SocketAddr = session["address"].as_str().unwrap().parse().unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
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

    let restart = ServerProcess::start(root, &config);
    let status_after = ready(root, &runtime).await;
    assert_eq!(status_after["instance_id"], status["instance_id"]);
    assert_eq!(
        status_after["published_commit"],
        receipt["receipt"]["commit"]
    );
    assert_ne!(status_after["run_id"], status["run_id"]);
    assert_eq!(fs::read(&config).unwrap(), original_config);
    restart.stop();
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
    assert_eq!(body["data_dir"], workspace.join("engine").to_str().unwrap());
    assert_eq!(
        body["runtime_dir"],
        workspace.join("runtime").to_str().unwrap()
    );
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
