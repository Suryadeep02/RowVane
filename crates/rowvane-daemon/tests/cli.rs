#![cfg(unix)]

use serde_json::Value;
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Output},
};

struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).unwrap();
        let path =
            std::env::temp_dir().join(format!("rowvane-cli-{:032x}", u128::from_be_bytes(nonce)));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
        .current_dir(root)
        .args(args)
        .output()
        .unwrap()
}
fn success(output: Output) -> serde_json::Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn stopped_ingest_validates_identity_and_commits_only_complete_transactions() {
    use rowvane_core::{
        DataType, Identifier, Value as Scalar,
        durable::{Id, StoredColumn, TableDefinition},
        storage::{CommitOutcome, EngineStore, StoreOptions},
        types::DecimalType,
    };
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;
    let root = Root::new();
    let data = root.0.join("data");
    let instance = Id::new("4ef7bec2-5a29-4fb8-b106-d13326067b14").unwrap();
    let table = Id::new("2fcd3883-9998-4377-a3e3-eaa3b79b0baf").unwrap();
    let key = Id::new("10ff79e3-f3e8-440f-89a3-df9e44d3fbd4").unwrap();
    let text = Id::new("536cff18-0876-44bd-bf60-b97170964f30").unwrap();
    let amount = DecimalType::new(28, 2).unwrap();
    let source = Id::new("dc96d8fe-99ca-4c32-9a56-a9d1fa26953b").unwrap();
    let mut store = EngineStore::initialize(&data, instance, StoreOptions::default()).unwrap();
    let columns = vec![
        StoredColumn {
            column_id: key.clone(),
            name: Identifier::new("id", false).unwrap(),
            data_type: DataType::Int64,
            nullable: false,
        },
        StoredColumn {
            column_id: text.clone(),
            name: Identifier::new("note", false).unwrap(),
            data_type: DataType::Text,
            nullable: true,
        },
        StoredColumn {
            column_id: Id::new("536cff18-0876-44bd-bf60-b97170964f31").unwrap(),
            name: Identifier::new("amount", false).unwrap(),
            data_type: DataType::Decimal(amount),
            nullable: true,
        },
        StoredColumn {
            column_id: Id::new("536cff18-0876-44bd-bf60-b97170964f32").unwrap(),
            name: Identifier::new("occurred", false).unwrap(),
            data_type: DataType::TimestampUtc,
            nullable: true,
        },
    ];
    assert!(matches!(
        store.create_table(
            table.clone(),
            TableDefinition {
                name: Identifier::new("facts", false).unwrap(),
                primary_key_column_id: key.clone(),
                columns: columns.clone(),
            }
        ),
        CommitOutcome::Committed(_)
    ));
    drop(store);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.0.join("progress"))
        .unwrap();
    let temp_sentinel = root.0.join("progress/progress.tmp");
    fs::write(&temp_sentinel, b"existing local file").unwrap();
    fs::set_permissions(&temp_sentinel, fs::Permissions::from_mode(0o600)).unwrap();
    let args = [
        "ingest-file",
        "--data-dir",
        "data",
        "--manifest",
        "manifest.json",
        "--input",
        "input.csv",
        "--progress-dir",
        "progress",
    ];
    let set_input = |bytes: &[u8], primary: &Id, sizes: [usize; 2]| {
        fs::write(root.0.join("input.csv"), bytes).unwrap();
        fs::write(
            root.0.join("manifest.json"),
            json!({
                "format_version":"1", "source_id":source, "table_id":table, "epoch":"1",
                "partitions":1, "partition":0, "mode":"versioned", "format":"csv",
                "file_sha256":format!("{:x}", Sha256::digest(bytes)),
                "primary_key_column_id":primary, "columns":columns, "transaction_rows":sizes,
            })
            .to_string(),
        )
        .unwrap();
    };
    let input = b"op,revision,id,note,amount,occurred\r\nupsert,1,1,\"first, note\",99999999999999999999999999.99,1969-12-31T18:59:59.999999-05:00\r\nupsert,1,2,null,null,null\r\nupsert,2,1,unsent,-0.01,-10\r\nupsert,2,3,should stay private,secret,1970-01-01T00:00:00Z\r\n";
    set_input(input, &text, [2, 2]);
    let wrong_key = run(&root.0, &args);
    assert!(
        String::from_utf8(wrong_key.stderr)
            .unwrap()
            .contains("IMPORT_NEEDS_RECONCILIATION")
    );
    assert!(!root.0.join("progress/progress.json").exists());
    set_input(input, &key, [6_000, 2]);
    fs::write(root.0.join("config.json"), json!({
        "data_dir":"data", "runtime_dir":"unused", "bind":"127.0.0.1:0", "limits":{"max_batch_ops":7000},
    }).to_string()).unwrap();
    let mut configured = args.to_vec();
    configured.extend(["--config", "config.json"]);
    assert!(
        String::from_utf8(run(&root.0, &configured).stderr)
            .unwrap()
            .contains("IMPORT_MANIFEST")
    );
    assert!(!root.0.join("progress/progress.json").exists());
    set_input(input, &key, [2, 2]);
    let output = run(&root.0, &args);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains("IMPORT_RECORD") && error.contains("line 5"),
        "{error}"
    );
    assert!(!error.contains("secret") && !error.contains("should stay private"));
    assert_eq!(fs::read(&temp_sentinel).unwrap(), b"existing local file");
    let store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    assert_eq!(store.source_status(&source, 0).unwrap().high_water.get(), 1);
    let rows = store.database().table_rows(table.as_str()).unwrap();
    assert_eq!(
        rows[&Scalar::Int64(Some(1))][1],
        Scalar::Text(Some("first, note".into()))
    );
    assert_eq!(rows[&Scalar::Int64(Some(2))][1], Scalar::Text(None));
    assert_eq!(
        rows[&Scalar::Int64(Some(1))][2],
        Scalar::parse_decimal(amount, "99999999999999999999999999.99").unwrap()
    );
    assert_eq!(
        rows[&Scalar::Int64(Some(2))][2],
        Scalar::Decimal(amount, None)
    );
    assert_eq!(
        rows[&Scalar::Int64(Some(1))][3],
        Scalar::TimestampUtc(Some(-1))
    );
    assert_eq!(rows[&Scalar::Int64(Some(2))][3], Scalar::TimestampUtc(None));
    let cut = store.published_commit();
    drop(store);

    let retry = run(&root.0, &args);
    assert_eq!(String::from_utf8(retry.stderr).unwrap(), error);
    let changed =
        b"op,revision,id,note,amount,occurred\nupsert,1,1,changed,0.01,-1\nupsert,1,2,null,null,null\nupsert,2,1,new,0.00,0\ndelete,2,2,,,\n";
    set_input(changed, &key, [2, 2]);
    let refused = run(&root.0, &args);
    assert!(!refused.status.success());
    assert!(
        String::from_utf8(refused.stderr)
            .unwrap()
            .contains("IMPORT_NEEDS_RECONCILIATION")
    );
    assert_eq!(
        EngineStore::open(&data, StoreOptions::default())
            .unwrap()
            .published_commit(),
        cut
    );
}

#[test]
fn demo_setup_installs_only_empty_schemas_in_a_fresh_directory() {
    use rowvane_core::storage::{EngineStore, StoreOptions};

    let root = Root::new();
    let demo = ["demo-init", "--sample", "revenue", "--data-dir", "sample"];
    let result = success(run(&root.0, &demo));
    assert_eq!(result["sample"], "revenue");
    assert_eq!(result["published_commit"], "2");
    assert_eq!(result["source_rows"], "0");

    let store = EngineStore::open(root.0.join("sample"), StoreOptions::default()).unwrap();
    assert_eq!(
        store.instance_id().as_str(),
        result["instance_id"].as_str().unwrap()
    );
    assert_eq!(store.published_commit(), 2);
    assert_eq!(store.catalog_operations().len(), 2);
    let sources = store.base_snapshot();
    assert_eq!(sources.len(), 2);
    assert!(sources.iter().all(|source| source.rows.is_empty()));
    assert!(
        sources
            .iter()
            .any(|source| source.name.as_str() == "customers")
    );
    assert!(
        sources
            .iter()
            .any(|source| source.name.as_str() == "orders")
    );
    drop(store);

    let refused = run(&root.0, &demo);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("DEMO_TARGET_EXISTS"));
    let retained = success(run(&root.0, &["inspect-log", "--data-dir", "sample"]));
    assert_eq!(retained["instance_id"], result["instance_id"]);
    assert_eq!(retained["published_commit"], "2");

    fs::create_dir(root.0.join("empty")).unwrap();
    assert!(
        !run(
            &root.0,
            &["demo-init", "--sample", "revenue", "--data-dir", "empty"]
        )
        .status
        .success()
    );
    assert_eq!(fs::read_dir(root.0.join("empty")).unwrap().count(), 0);
    assert!(
        !run(
            &root.0,
            &["demo-init", "--sample", "other", "--data-dir", "unused"]
        )
        .status
        .success()
    );
    assert!(!root.0.join("unused").exists());
}

#[test]
fn recorded_revenue_trace_contains_exact_six_steps_and_no_user_workspace_paths() {
    let root = Root::new();
    let output = run(&root.0, &["demo-trace", "--sample", "revenue"]);
    assert!(output.stdout.len() <= 512 * 1024);
    let recorded = success(output);
    assert_eq!(recorded["mode"], "recorded_synthetic_memory");
    assert_eq!(recorded["scenario"], "revenue");
    let steps = recorded["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 6);
    for (index, step) in steps.iter().enumerate() {
        assert_eq!(step["commit"], (4 + index).to_string());
        assert_eq!(step["observation"]["base_commit"], (3 + index).to_string());
        assert_eq!(step["observation"]["omitted_records"], "0");
    }
    assert!(
        steps[1]["observation"]["records"]
            .as_array()
            .unwrap()
            .iter()
            .any(|record| record["phase"] == "row_delta"
                && record["operator"] == "aggregate"
                && record["weight"] == "1"
                && record["row"][1]["value"] == "21500")
    );
    assert_eq!(steps[4]["result_rows"].as_array().unwrap().len(), 1);
    assert_eq!(steps[5]["result_rows"][0]["values"][1]["value"], "29500");
    assert_eq!(fs::read_dir(&root.0).unwrap().count(), 0);
    assert!(
        !run(&root.0, &["demo-trace", "--sample", "other"])
            .status
            .success()
    );
}

#[test]
fn export_results_spools_the_exact_stopped_cut_without_overwriting_files() {
    use rowvane_core::{
        Identifier,
        durable::Id,
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    use sha2::{Digest, Sha256};

    let root = Root::new();
    success(run(
        &root.0,
        &["demo-init", "--sample", "revenue", "--data-dir", "sample"],
    ));
    let view = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4f7";
    let mut store = EngineStore::open(root.0.join("sample"), StoreOptions::default()).unwrap();
    assert!(matches!(
        store.register_view(
            Id::new(view).unwrap(),
            Identifier::new("order_count", false).unwrap(),
            "SELECT COUNT(*) AS n FROM orders".into()
        ),
        CommitOutcome::Committed(_)
    ));
    drop(store);
    let args = [
        "export-results",
        "--data-dir",
        "sample",
        "--view",
        view,
        "--commit",
        "current",
        "--output",
        "result.ndjson",
    ];
    let reported = success(run(&root.0, &args));
    let data_path = root.0.join("result.ndjson");
    let bytes = fs::read(&data_path).unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    let lines = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["published_commit"], "3");
    assert_eq!(lines[0]["view_id"], view);
    assert_eq!(lines[1]["values"][0]["value"], "0");
    let manifest_path = root.0.join("result.ndjson.manifest.json");
    let manifest_bytes = fs::read(&manifest_path).unwrap();
    let manifest: Value = serde_json::from_slice(&manifest_bytes).unwrap();
    assert_eq!(reported, manifest);
    assert_eq!(manifest["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(manifest["bytes"], bytes.len().to_string());
    assert!(!run(&root.0, &args).status.success());
    assert_eq!(fs::read(&data_path).unwrap(), bytes);
    assert_eq!(fs::read(&manifest_path).unwrap(), manifest_bytes);
    let mut unsafe_args = args;
    unsafe_args[8] = "sample/result.ndjson";
    assert!(!run(&root.0, &unsafe_args).status.success());
    assert!(!root.0.join("sample/result.ndjson").exists());
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::fs::MetadataExt;
        let data = root.0.join("sample").canonicalize().unwrap();
        let alias = Path::new("/System/Volumes/Data").join(data.strip_prefix("/").unwrap());
        if let Ok(alias_meta) = fs::metadata(&alias) {
            let meta = fs::metadata(data).unwrap();
            if (alias_meta.dev(), alias_meta.ino()) == (meta.dev(), meta.ino()) {
                let target = alias.join("alias.ndjson");
                unsafe_args[8] = target.to_str().unwrap();
                assert!(!run(&root.0, &unsafe_args).status.success());
                assert!(!target.exists());
            }
        }
    }
    assert!(fs::read_dir(&root.0).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".partial")
    }));
}

#[cfg(target_os = "macos")]
#[test]
fn export_refuses_inherited_read_access_before_writing_snapshot_bytes() {
    use rowvane_core::{
        Identifier,
        durable::Id,
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    let root = Root::new();
    success(run(
        &root.0,
        &["demo-init", "--sample", "revenue", "--data-dir", "sample"],
    ));
    let view = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4f7";
    let mut store = EngineStore::open(root.0.join("sample"), StoreOptions::default()).unwrap();
    assert!(matches!(
        store.register_view(
            Id::new(view).unwrap(),
            Identifier::new("order_count", false).unwrap(),
            "SELECT COUNT(*) AS n FROM orders".into()
        ),
        CommitOutcome::Committed(_)
    ));
    drop(store);
    let output = root.0.join("output");
    fs::DirBuilder::new().mode(0o700).create(&output).unwrap();
    assert!(
        Command::new("/bin/chmod")
            .args([
                "+a",
                "everyone allow read,readattr,file_inherit,directory_inherit,only_inherit"
            ])
            .arg(&output)
            .status()
            .unwrap()
            .success()
    );
    let response = run(
        &root.0,
        &[
            "export-results",
            "--data-dir",
            "sample",
            "--view",
            view,
            "--commit",
            "current",
            "--output",
            "output/result.ndjson",
        ],
    );
    assert!(!response.status.success());
    assert!(String::from_utf8_lossy(&response.stderr).contains("ACL"));
    assert_eq!(fs::read_dir(output).unwrap().count(), 0);
}

#[test]
fn cli_can_initialize_verify_backup_and_open_a_guarded_replacement() {
    let root = Root::new();
    let initialized = success(run(&root.0, &["init", "--data-dir", "source"]));
    let instance = initialized["instance_id"].as_str().unwrap();
    assert!(
        !run(&root.0, &["init", "--data-dir", "source"])
            .status
            .success()
    );
    let backup = success(run(
        &root.0,
        &["backup", "--data-dir", "source", "--package", "bundle"],
    ));
    assert_eq!(backup["instance_id"], instance);
    assert_eq!(
        backup,
        success(run(&root.0, &["verify-backup", "--package", "bundle"]))
    );
    let restored = success(run(
        &root.0,
        &["restore", "--package", "bundle", "--data-dir", "recovered"],
    ));
    assert_eq!(restored["reconciliation_required"], true);
    let status = success(run(&root.0, &["status", "--data-dir", "recovered"]));
    assert_eq!(status["lifecycle"], "reconciliation_required");
    assert_eq!(status["instance_id"], instance);
    assert!(
        !run(&root.0, &["checkpoint", "--data-dir", "recovered"])
            .status
            .success()
    );
    assert!(
        !run(&root.0, &["status", "--data-dir", "source", "--typo", "a"])
            .status
            .success()
    );
}

#[test]
fn server_config_refuses_unknown_keys_before_opening_paths() {
    let root = Root::new();
    fs::write(root.0.join("config.json"),br#"{"bind":"127.0.0.1:0","data_dir":"missing","runtime_dir":"missing","limits":{"checkpiont_commits":"10"}}"#).unwrap();
    let output = run(&root.0, &["serve", "--config", "config.json"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unknown field"));
}

#[tokio::test]
async fn binary_serves_from_strict_config_with_private_runtime() {
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Stdio},
        time::Duration,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    struct OwnedChild(Child);
    impl Drop for OwnedChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let root = Root::new();
    success(run(&root.0, &["init", "--data-dir", "source"]));
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.0.join("runtime"))
        .unwrap();
    fs::write(root.0.join("config.json"),br#"{"bind":"127.0.0.1:0","data_dir":"source","runtime_dir":"runtime","limits":{"checkpoint_commits":"1000","group_commit":true}}"#).unwrap();
    let mut child = OwnedChild(
        Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .current_dir(&root.0)
            .args(["serve", "--config", "config.json"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut line = String::new();
        let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
        let _ = tx.send(result);
    });
    let line = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    reader.join().unwrap();
    let startup: serde_json::Value = serde_json::from_str(&line).unwrap();
    let address = startup["listening"].as_str().unwrap();
    assert!(startup.get("bearer_token").is_none());
    let session: serde_json::Value =
        serde_json::from_slice(&fs::read(root.0.join("runtime/session.json")).unwrap()).unwrap();
    assert_eq!(session["address"], address);
    let bearer = session["bearer_token"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5),async {
        loop {
            let mut conn=tokio::net::TcpStream::connect(address).await.unwrap();
            conn.write_all(format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {bearer}\r\n\r\n").as_bytes()).await.unwrap();
            let mut response=String::new();
            conn.read_to_string(&mut response).await.unwrap();
            let (head,body)=response.split_once("\r\n\r\n").unwrap();
            let body: Value = serde_json::from_str(body).unwrap();
            if head.starts_with("HTTP/1.1 200 ") {
                assert!(body["capabilities"].as_array().unwrap().contains(&Value::from("group_commit")));
                break;
            }
            assert!(head.starts_with("HTTP/1.1 503 "));
            assert_eq!(body["error"]["code"], "NOT_READY");
            assert_eq!(body["error"]["retryable"], true);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
}

#[test]
fn stopped_operator_commands_use_the_same_recovery_preset_as_serve() {
    let root = Root::new();
    success(run(&root.0, &["init", "--data-dir", "source"]));
    fs::write(root.0.join("tiny.json"),br#"{"bind":"127.0.0.1:0","data_dir":"source","runtime_dir":"runtime","limits":{"max_staged_bytes":"100"}}"#).unwrap();
    let refused = run(&root.0, &["inspect-log", "--config", "tiny.json"]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("RECOVERY_RESOURCE_INCOMPATIBLE"),
        "{stderr}"
    );
    fs::write(root.0.join("adequate.json"),br#"{"bind":"127.0.0.1:0","data_dir":"source","runtime_dir":"runtime","limits":{"max_staged_bytes":"67108864"}}"#).unwrap();
    assert_eq!(
        success(run(&root.0, &["inspect-log", "--config", "adequate.json"]))["published_commit"],
        "0"
    );
    success(run(
        &root.0,
        &["backup", "--config", "adequate.json", "--package", "bundle"],
    ));
    success(run(
        &root.0,
        &[
            "verify-backup",
            "--config",
            "adequate.json",
            "--package",
            "bundle",
        ],
    ));
    let missing_destination = run(
        &root.0,
        &[
            "restore",
            "--config",
            "adequate.json",
            "--package",
            "bundle",
        ],
    );
    assert!(!missing_destination.status.success());
    assert!(String::from_utf8_lossy(&missing_destination.stderr).contains("missing --data-dir"));
    success(run(
        &root.0,
        &[
            "restore",
            "--config",
            "adequate.json",
            "--data-dir",
            "restored",
            "--package",
            "bundle",
        ],
    ));
}
