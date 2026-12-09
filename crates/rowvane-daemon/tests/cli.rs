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
fn fingerprint_request_uses_the_same_typed_mutation_digest_as_the_gateway() {
    use rowvane_core::durable::{Request, request_sha256};
    use serde_json::json;
    let root = Root::new();
    let file = root.0.join("batch.json");
    let command = || run(&root.0, &["fingerprint-request", "--request", "batch.json"]);
    let table_id = "4ef7bec2-5a29-4fb8-b106-d13326067b14";
    let operations = json!([
        {"op":"insert", "table_id":table_id, "row":[{"type":"text", "value":"private text"}]},
        {"op":"insert", "table_id":table_id, "row":[{"type":"int64", "value":"9007199254740993"}]},
    ]);
    let batch =
        json!({"expected_commit":"5", "mutations":operations, "schema_versions":{table_id:"7"}});
    let durable: Request = serde_json::from_value(json!({
        "expected_commit":batch["expected_commit"],
        "operations":operations,
        "schema_versions":batch["schema_versions"],
    }))
    .unwrap();
    let expected = request_sha256(&durable).unwrap();
    fs::write(&file, serde_json::to_vec_pretty(&batch).unwrap()).unwrap();
    assert_eq!(
        success(command()),
        json!({
            "format_version":"1", "request_sha256":expected, "operation_count":2,
        })
    );
    fs::write(
        &file,
        format!(
            "{{\"mutations\":{},\"schema_versions\":{},\"expected_commit\":\"5\"}}",
            operations, batch["schema_versions"]
        ),
    )
    .unwrap();
    assert_eq!(success(command())["request_sha256"], expected);
    for edit in [
        json!({"expected_commit":"6", "mutations":operations, "schema_versions":batch["schema_versions"]}),
        json!({"expected_commit":"5", "mutations":[operations[1], operations[0]], "schema_versions":batch["schema_versions"]}),
        json!({"expected_commit":"5", "mutations":operations, "schema_versions":{table_id:"8"}}),
    ] {
        fs::write(&file, serde_json::to_vec(&edit).unwrap()).unwrap();
        assert_ne!(success(command())["request_sha256"], expected);
    }
    for invalid in [
        br#"{"mutations":[],"mutations":[]}"#.to_vec(),
        br#"{"mutations":[],"sequence":"1"}"#.to_vec(),
        vec![b' '; 1_048_577],
    ] {
        fs::write(&file, invalid).unwrap();
        let refused = command();
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
    }
}

#[test]
fn retention_report_and_compaction_use_the_stopped_owner() {
    use rowvane_core::{
        durable::{Id, RegistrationDefinition},
        storage::{CheckpointOutcome, CommitOutcome, EngineStore, StoreOptions},
    };
    let root = Root::new();
    let path = root.0.join("data");
    let instance = Id::new("4ef7bec2-5a29-4fb8-b106-d13326067b14").unwrap();
    let producer = Id::new("2fcd3883-9998-4377-a3e3-0ea3b79b0baf").unwrap();
    let mut engine = EngineStore::initialize(path, instance, StoreOptions::default()).unwrap();
    assert!(matches!(
        engine.register_producer(
            producer,
            RegistrationDefinition {
                label: "private synthetic label".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(engine);

    let report = || success(run(&root.0, &["retention-report", "--data-dir", "data"]));
    let before = report();
    assert_eq!(before["engine"]["previous_recovery"]["files"], 2);
    assert!(!before.to_string().contains("private synthetic label"));
    let compacted = success(run(&root.0, &["compact-history", "--data-dir", "data"]));
    assert_eq!(compacted["retired_files"], 2);
    let after = report();
    assert_eq!(after["engine"]["previous_recovery"]["files"], 0);
    assert_eq!(after["published_commit"], before["published_commit"]);
}

#[test]
fn stopped_ingest_validates_the_file_and_replays_complete_transactions() {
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
    let valid = b"op,revision,id,note,amount,occurred\r\nupsert,1,1,\"first, note\",99999999999999999999999999.99,1969-12-31T18:59:59.999999-05:00\r\nupsert,1,2,null,null,null\r\n";
    let input = [valid.as_slice(), b"upsert,2,1,unsent,-0.01,-10\r\nupsert,2,3,should stay private,secret,1970-01-01T00:00:00Z\r\n"].concat();
    set_input(&input, &text, [2, 2]);
    let wrong_key = run(&root.0, &args);
    assert!(
        String::from_utf8(wrong_key.stderr)
            .unwrap()
            .contains("IMPORT_NEEDS_RECONCILIATION")
    );
    assert!(!root.0.join("progress/progress.json").exists());
    set_input(&input, &key, [6_000, 2]);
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
    set_input(&input, &key, [2, 2]);
    let output = run(&root.0, &args);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains("IMPORT_RECORD") && error.contains("line 5"),
        "{error}"
    );
    assert!(!error.contains("secret") && !error.contains("should stay private"));
    assert_eq!(fs::read(&temp_sentinel).unwrap(), b"existing local file");
    assert!(!root.0.join("progress/progress.json").exists());
    let store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 1);
    assert_eq!(
        store.source_status(&source, 0).unwrap_err().code,
        "UNKNOWN_SOURCE"
    );
    assert!(
        store
            .database()
            .table_rows(table.as_str())
            .unwrap()
            .is_empty()
    );
    drop(store);
    let retry = run(&root.0, &args);
    assert_eq!(String::from_utf8(retry.stderr).unwrap(), error);

    set_input(valid, &key, [1, 1]);
    let loaded = run(&root.0, &args);
    assert!(
        loaded.status.success(),
        "{}",
        String::from_utf8_lossy(&loaded.stderr)
    );
    assert_eq!(run(&root.0, &args).stdout, loaded.stdout);
    assert_eq!(fs::read(&temp_sentinel).unwrap(), b"existing local file");
    let store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    assert_eq!(store.source_status(&source, 0).unwrap().high_water.get(), 2);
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
    let sources = store.base_snapshot().unwrap();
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
    let verify = |path, digest| {
        let mut args = vec!["verify-results", "--input", path];
        if let Some(digest) = digest {
            args.extend(["--sha256", digest]);
        }
        run(&root.0, &args)
    };
    let expected_digest = manifest["sha256"].as_str().unwrap();
    let files_before = fs::read_dir(&root.0).unwrap().count();
    assert_eq!(success(verify("result.ndjson", None)), manifest);
    assert_eq!(
        success(verify("result.ndjson", Some(expected_digest))),
        manifest
    );
    assert_eq!(fs::read_dir(&root.0).unwrap().count(), files_before);

    let candidate = |contents: &[u8], completion: &Value| {
        fs::write(root.0.join("candidate.ndjson"), contents).unwrap();
        fs::write(
            root.0.join("candidate.ndjson.manifest.json"),
            serde_json::to_vec(completion).unwrap(),
        )
        .unwrap();
    };
    let changed = |value: &str| {
        let mut row = lines[1].clone();
        row["values"][0]["value"] = value.into();
        let data = format!("{}\n{row}\n", text.lines().next().unwrap());
        let mut completion = manifest.clone();
        completion["bytes"] = data.len().to_string().into();
        completion["sha256"] = format!("{:x}", Sha256::digest(data.as_bytes())).into();
        (data, completion)
    };
    let refused = |result: Output, code: &str| {
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains(code), "{error}");
    };
    let (other, other_manifest) = changed("1");
    candidate(other.as_bytes(), &other_manifest);
    assert_eq!(success(verify("candidate.ndjson", None)), other_manifest);
    refused(
        verify("candidate.ndjson", Some(expected_digest)),
        "EXPORT_DIGEST_MISMATCH",
    );
    refused(
        verify("result.ndjson", Some("not-a-digest")),
        "64 lowercase hexadecimal",
    );
    candidate(&bytes, &other_manifest);
    refused(verify("candidate.ndjson", None), "EXPORT_INCOMPLETE");
    candidate(&bytes[..bytes.len() - 1], &manifest);
    refused(verify("candidate.ndjson", None), "EXPORT_INCOMPLETE");
    let (invalid, invalid_manifest) = changed("01");
    candidate(invalid.as_bytes(), &invalid_manifest);
    refused(verify("candidate.ndjson", None), "EXPORT_INCOMPLETE");

    let converted = success(run(
        &root.0,
        &[
            "convert-results",
            "--input",
            "result.ndjson",
            "--output",
            "result.csv",
        ],
    ));
    assert_eq!(converted["published_commit"], "3");
    assert_eq!(
        fs::read(root.0.join("result.csv")).unwrap(),
        b"n,rowvane_multiplicity\r\n0,1\r\n"
    );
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

#[test]
fn stopped_configuration_resolves_paths_from_the_selected_base() {
    use serde_json::json;
    use std::os::unix::fs::symlink;

    let root = Root::new();
    let cwd = root.0.join("caller");
    let configs = root.0.join("configuration files");
    fs::create_dir(&cwd).unwrap();
    fs::create_dir(&configs).unwrap();
    let file = configs.join("options.json");
    let alias = cwd.join("config-alias.json");
    symlink(&file, &alias).unwrap();
    let write = |document: &Value| fs::write(&file, document.to_string()).unwrap();
    let invoke = |command| run(&cwd, &[command, "--config", "config-alias.json"]);
    let mut document = json!({
        "bind":"127.0.0.1:0","data_dir":"engine","runtime_dir":"runtime",
    });

    write(&document);
    let legacy = success(invoke("init"));
    assert!(cwd.join("engine").is_dir());
    assert!(!configs.join("engine").exists());
    assert_eq!(
        success(invoke("inspect-log"))["instance_id"],
        legacy["instance_id"]
    );

    document["path_base"] = json!("config_directory");
    write(&document);
    let relative = success(invoke("init"));
    assert_ne!(relative["instance_id"], legacy["instance_id"]);
    assert!(configs.join("engine").is_dir());
    assert_eq!(
        success(invoke("inspect-log"))["instance_id"],
        relative["instance_id"]
    );

    document["data_dir"] = json!(cwd.join("engine"));
    write(&document);
    assert_eq!(
        success(invoke("inspect-log"))["instance_id"],
        legacy["instance_id"]
    );

    document["data_dir"] = json!("uncreated");
    document["path_base"] = json!("unknown_base");
    write(&document);
    let refused = invoke("init");
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("unknown variant"));
    assert!(!cwd.join("uncreated").exists());
    assert!(!configs.join("uncreated").exists());
}

#[test]
fn file_based_doctor_finds_an_external_recovery_key_from_another_directory() {
    use rowvane_core::{
        durable::Id,
        privacy::WorkspaceKey,
        storage::{EngineStore, StoreOptions},
    };
    use serde_json::json;
    use std::{os::unix::fs::PermissionsExt, sync::Arc};

    let root = Root::new();
    let config_parent = root.0.join("workspace");
    let actual_keys = root.0.join("recovery");
    let cwd = root.0.join("other/caller");
    for directory in [
        &config_parent,
        &actual_keys,
        &cwd,
        &root.0.join("other/recovery"),
    ] {
        fs::create_dir_all(directory).unwrap();
    }
    let runtime = config_parent.join("runtime");
    fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
    let instance = Id::new("66f2e50f-6611-452e-978a-f8d41a345a45").unwrap();
    let key = Arc::new(WorkspaceKey::generate().unwrap());
    let data = config_parent.join("data");
    drop(
        EngineStore::initialize(
            &data,
            instance,
            StoreOptions {
                workspace_key: Some(Arc::clone(&key)),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let actual_key = actual_keys.join("wrapped.key");
    let instance_bytes = 0x66f2_e50f_6611_452e_978a_f8d4_1a34_5a45u128.to_be_bytes();
    let packet = key
        .wrap_recovery_key(instance_bytes, b"fixture passphrase")
        .unwrap();
    fs::write(&actual_key, &packet).unwrap();
    fs::set_permissions(&actual_key, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(root.0.join("other/recovery/wrapped.key"), b"unrelated").unwrap();
    let file = config_parent.join("config.json");
    let mut config = json!({
        "path_base":"config_directory","bind":"127.0.0.1:0","data_dir":data,
        "runtime_dir":"runtime","key_file":"../recovery/wrapped.key",
    });
    fs::write(&file, config.to_string()).unwrap();
    let doctor = || {
        let result = run(&cwd, &["doctor", "--config", file.to_str().unwrap()]);
        serde_json::from_slice::<Value>(&result.stdout).unwrap()
    };
    let observed = doctor();
    assert_eq!(
        observed["checks"]["engine"]["authentication"],
        "pending_unlock"
    );
    assert_eq!(observed["checks"]["runtime"]["code"], "OK");
    assert_eq!(observed["checks"]["key"]["code"], "UNLOCK_REQUIRED");
    assert_eq!(fs::read(&actual_key).unwrap(), packet);
    assert!(!runtime.join("session.json").exists());

    config["key_file"] = json!(actual_key);
    fs::write(&file, config.to_string()).unwrap();
    assert_eq!(doctor()["checks"]["key"]["code"], "UNLOCK_REQUIRED");
    fs::set_permissions(&actual_key, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(doctor()["checks"]["key"]["code"], "PERMISSIONS");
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

#[test]
fn binary_initializes_disk_state_and_can_checkpoint_and_reopen_without_config() {
    use rowvane_core::{
        DataType, Identifier, Value as Scalar,
        database::Mutation,
        durable::{Id, RegistrationDefinition, Request, StoredColumn, TableDefinition},
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    let root = Root::new();
    fs::write(
        root.0.join("disk.json"),
        br#"{"bind":"127.0.0.1:0","data_dir":"source","runtime_dir":"runtime","limits":{"disk_state":true,"max_live_segment_bytes":"512"}}"#,
    ).unwrap();
    success(run(&root.0, &["init", "--config", "disk.json"]));
    success(run(
        &root.0,
        &[
            "backup",
            "--config",
            "disk.json",
            "--package",
            "empty-package",
        ],
    ));
    let restored = success(run(
        &root.0,
        &[
            "restore",
            "--data-dir",
            "empty-restore",
            "--package",
            "empty-package",
        ],
    ));
    assert_eq!(restored["recovered_commit"], "0");
    let mut store = EngineStore::open(root.0.join("source"), StoreOptions::default()).unwrap();
    assert!(store.options().disk_state);
    let id = |n| Id::new(&format!("12345678-1234-4000-8000-{n:012x}")).unwrap();
    let name = |text| Identifier::new(text, false).unwrap();
    let table = id(1);
    let view = id(2);
    let producer = id(3);
    assert!(matches!(
        store.create_table(
            table.clone(),
            TableDefinition {
                name: name("facts"),
                primary_key_column_id: id(4),
                columns: vec![
                    StoredColumn {
                        column_id: id(4),
                        name: name("id"),
                        data_type: DataType::Int64,
                        nullable: false
                    },
                    StoredColumn {
                        column_id: id(5),
                        name: name("note"),
                        data_type: DataType::Text,
                        nullable: true
                    },
                ],
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        store.register_view(
            view.clone(),
            name("total"),
            "SELECT COUNT(*) AS n FROM facts".into()
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        store.register_producer(
            producer.clone(),
            RegistrationDefinition {
                label: "writer".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    let put = |note| Request {
        expected_commit: None,
        schema_versions: Default::default(),
        operations: vec![Mutation::Upsert {
            table_id: table.as_str().into(),
            row: vec![Scalar::Int64(Some(1)), Scalar::Text(note)],
        }],
    };
    assert!(matches!(
        store.submit(&producer, 1, put(None)),
        CommitOutcome::Committed(_)
    ));
    drop(store);
    let limits = rowvane_core::limits::Limits {
        max_live_segment_bytes: 512,
        ..Default::default()
    };
    let mut store = EngineStore::open(
        root.0.join("source"),
        StoreOptions {
            limits,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(
        store.submit(&producer, 2, put(Some("x".repeat(1024)))),
        CommitOutcome::Rejected(error) if error.code == "SEGMENT_LIMIT"
    ));
    assert_eq!(store.published_commit(), 4);
    assert!(matches!(
        store.submit(&producer, 2, put(Some("short".into()))),
        CommitOutcome::Committed(_)
    ));
    drop(store);
    success(run(&root.0, &["checkpoint", "--config", "disk.json"]));
    let status = success(run(&root.0, &["status", "--data-dir", "source"]));
    assert_eq!(status["published_commit"], "5");
    assert_eq!(status["replayed_frames"], "0");
    let mut store = EngineStore::open(root.0.join("source"), StoreOptions::default()).unwrap();
    assert_eq!(store.database().table_row_count(table.as_str()).unwrap(), 1);
    let pin = store.pin_base_rows(&table).unwrap();
    let mut notes = Vec::new();
    store
        .visit_pinned_base(&pin, |row| {
            notes.push(row[1].clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(notes, [Scalar::Text(Some("short".into()))]);
    let snapshot = store.snapshot(view.as_str()).unwrap();
    assert_eq!(
        snapshot.result.rows().iter().next(),
        Some((&vec![Scalar::Int128(Some(1))], &1))
    );
}
