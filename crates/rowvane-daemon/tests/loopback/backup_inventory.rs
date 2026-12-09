use super::*;
use serde_json::json;
use std::path::Path;

const TABLE: &str = "e906e57b-f773-44df-8a90-9012bcaa5701";
const KEY: &str = "e906e57b-f773-44df-8a90-9012bcaa5702";
const NOTE: &str = "e906e57b-f773-44df-8a90-9012bcaa5703";
const VIEW: &str = "e906e57b-f773-44df-8a90-9012bcaa5704";
const SOURCE: &str = "e906e57b-f773-44df-8a90-9012bcaa5705";
const REPLACE: &str = "e906e57b-f773-44df-8a90-9012bcaa5706";

async fn inspect_required(root: &Path, command: &str, package: &str) -> std::process::Output {
    run_cli(
        root,
        &[
            command,
            "--package",
            package,
            "--requirements",
            "requirements.json",
        ],
    )
    .await
}

fn refused(result: std::process::Output, code: &str) {
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(!result.status.success(), "{error}");
    assert!(result.stdout.is_empty());
    assert!(error.contains(code), "{error}");
}

async fn serve(
    root: &Path,
) -> (
    SocketAddr,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let server = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &root.join("data"),
        &root.join("runtime"),
        &root.join("gateway"),
    )
    .await
    .unwrap();
    start_submit_server(server, root).await
}

fn source_change(offset: &str, note: &str) -> Value {
    json!({"source_id":SOURCE,"epoch":"1","partition":1,"offset":offset,"events":[{
        "revision":offset,"change":{"op":"upsert","row":[
            {"type":"int64","value":"9007199254740993"},{"type":"text","value":note},
        ]},
    }]})
}

async fn package(root: &Path, command: &str, name: &str) -> Value {
    let mut args = vec![command, "--package", name];
    if command.starts_with("backup") {
        args.extend(["--data-dir", "data"]);
    }
    if command == "backup-workspace" {
        args.extend(["--gateway-dir", "gateway"]);
    }
    submit_receipt(run_cli(root, &args).await)
}

fn assert_inventory(report: &Value, generation: &str, offset: &str, ended: bool) {
    assert_eq!(report["format_version"], "1");
    assert_eq!(
        report["reports"],
        json!([{ "view_id":VIEW, "name":"Incoming notes", "generation":generation }])
    );
    assert_eq!(
        report["sources"],
        json!([{
            "source_id":SOURCE,"table_id":TABLE,"epoch":"1","schema_version":"1","mode":"versioned","retention":"keep_rows",
            "partitions":[
                {"partition":0,"high_water":"0","control_sequence":if ended {"1"} else {"0"},"partition_ended":ended},
            {"partition":1,"high_water":offset,"control_sequence":if ended {"1"} else {"0"},"partition_ended":false},
            ],
        }])
    );
    let rendered = report.to_string();
    for private in [
        "sql_marker_one",
        "sql_marker_two",
        "private row before",
        "private row after",
        "9007199254740993",
        "authentication",
    ] {
        assert!(
            !rendered.contains(private),
            "unexpected field or value {private}"
        );
    }
}

#[tokio::test]
async fn disk_state_backup_refuses_logical_rolling_requirements_like_the_live_daemon() {
    let options = StoreOptions {
        disk_state: true,
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let root = &roots.0;
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &root.join("data"),
        &root.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, root).await;
    let ready = catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":TABLE,"definition":{"name":"cold_items","primary_key_column_id":KEY,"columns":[
            {"column_id":KEY,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    fs::write(
        root.join("requirements.json"),
        json!({
            "format_version":"3","instance_id":ready["instance_id"],"lineage":{"kind":"original"},
            "positions":[],"rolling_clocks":[{"source_id":SOURCE,"epoch":"1",
                "min_rolling_time":{"type":"timestamp_utc","value":"100"}}],
        })
        .to_string(),
    )
    .unwrap();
    refused(
        run_cli(
            root,
            &[
                "check-source-progress",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "requirements.json",
            ],
        )
        .await,
        "SOURCE_WAIT_ROLLING_UNAVAILABLE",
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    package(root, "backup", "cold-package").await;
    assert_eq!(
        package(root, "inspect-backup", "cold-package").await["commit"],
        ready["commit_id"]
    );
    refused(
        inspect_required(root, "inspect-backup", "cold-package").await,
        "SOURCE_WAIT_ROLLING_UNAVAILABLE",
    );
}

#[tokio::test]
async fn stopped_backup_inventory_reports_the_exact_verified_cuts_without_restoring() {
    let roots = Roots::new();
    let root = &roots.0;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("gateway"))
        .unwrap();
    let (address, auth, stop, server) = serve(root).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":TABLE,"definition":{"name":"incoming","primary_key_column_id":KEY,"columns":[
                {"column_id":KEY,"name":"id","type":"int64","nullable":false},
                {"column_id":NOTE,"name":"note","type":"text","nullable":true},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":VIEW,"name":"Incoming notes","sql":"SELECT note AS sql_marker_one FROM incoming",
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":SOURCE,"definition":{"table_id":TABLE,"mode":"versioned","partitions":2},
        }),
    )
    .await;
    let first = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        source_change("1", "private row before"),
    )
    .await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();

    let first_engine = package(root, "backup", "engine-first").await;
    let first_pair = package(root, "backup-workspace", "pair-first").await;
    let engine_bytes = persisted_bytes(&root.join("engine-first"));
    let pair_bytes = persisted_bytes(&root.join("pair-first"));
    let stopped_runtime = persisted_bytes(&root.join("runtime"));
    let original = package(root, "inspect-backup", "engine-first").await;
    let coordinated = package(root, "inspect-workspace-backup", "pair-first").await;
    assert_eq!(original["kind"], "engine");
    assert_eq!(coordinated["kind"], "workspace");
    assert_eq!(
        original["engine_index_sha256"],
        first_engine["index_sha256"]
    );
    assert_eq!(
        coordinated["engine_index_sha256"],
        first_pair["engine"]["index_sha256"]
    );
    assert!(original.get("workspace_manifest_sha256").is_none());
    let manifest_digest = coordinated["workspace_manifest_sha256"].as_str().unwrap();
    use sha2::{Digest, Sha256};
    assert_eq!(
        manifest_digest,
        format!(
            "{:x}",
            Sha256::digest(fs::read(root.join("pair-first/COMPLETE")).unwrap())
        )
    );
    for document in [&original, &coordinated] {
        assert_eq!(document["instance_id"], first_engine["instance_id"]);
        assert_eq!(document["commit"], first["receipt"]["commit"]);
        assert_inventory(document, "1", "1", false);
    }
    assert_eq!(
        package(root, "verify-backup", "engine-first").await,
        first_engine
    );
    assert_eq!(
        package(root, "verify-workspace-backup", "pair-first").await,
        first_pair
    );
    assert_eq!(persisted_bytes(&root.join("engine-first")), engine_bytes);
    assert_eq!(persisted_bytes(&root.join("pair-first")), pair_bytes);
    assert_eq!(persisted_bytes(&root.join("runtime")), stopped_runtime);

    let (address, auth, stop, server) = serve(root).await;
    let replaced = catalog_fixture_post(address, &auth, "catalog/view-replacements", json!({
        "operation_id":REPLACE,"view_id":VIEW,"expected_generation":"1","expected_commit":first["receipt"]["commit"],
        "sql":"SELECT note AS sql_marker_two FROM incoming",
    })).await;
    assert_eq!(replaced["generation"], "2");
    catalog_fixture_post(address, &auth, "source-controls", json!({
        "source_id":SOURCE,"epoch":"1","partition":0,"sequence":"1","expected_offset":"0","action":{"op":"end_partition"},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":SOURCE,"epoch":"1","partition":1,"sequence":"1","expected_offset":"1",
            "action":{"op":"advance_watermark","watermark":{"type":"timestamp_utc","value":"100"}},
        }),
    )
    .await;
    let last = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        source_change("2", "private row after"),
    )
    .await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();

    let second_pair = package(root, "backup-workspace", "pair-second").await;
    let before_inspect = persisted_bytes(root);
    let later = package(root, "inspect-workspace-backup", "pair-second").await;
    assert_eq!(later["instance_id"], original["instance_id"]);
    assert_eq!(later["commit"], last["receipt"]["commit"]);
    assert_eq!(
        later["engine_index_sha256"],
        second_pair["engine"]["index_sha256"]
    );
    assert_ne!(
        later["workspace_manifest_sha256"],
        coordinated["workspace_manifest_sha256"]
    );
    assert_inventory(&later, "2", "2", true);
    assert_eq!(
        package(root, "inspect-workspace-backup", "pair-first").await,
        coordinated
    );
    assert_eq!(persisted_bytes(root), before_inspect);

    let input = root.join("requirements.json");
    let mut wanted = json!({
        "format_version":"1", "instance_id":original["instance_id"], "lineage":{"kind":"original"},
        "positions":[{"source_id":SOURCE,"partition":1,"epoch":"1","min_offset":"2"}],
    });
    fs::write(&input, wanted.to_string()).unwrap();
    for (command, name, status, offset) in [
        ("inspect-backup", "engine-first", "waiting", "1"),
        ("inspect-workspace-backup", "pair-first", "waiting", "1"),
        ("inspect-workspace-backup", "pair-second", "ready", "2"),
    ] {
        let result = submit_receipt(inspect_required(root, command, name).await);
        assert_eq!(result["lineage"], wanted["lineage"]);
        assert_eq!(
            result["source_progress"],
            json!({
                "requirements_version":"1", "status":status, "positions":[{
                    "source_id":SOURCE,"table_id":TABLE,"epoch":"1","partition":1,"min_offset":"2",
                    "high_water":offset,"state":if status == "ready" {"reached"} else {"waiting"},"partition_ended":false,
                }],
            })
        );
    }
    wanted["positions"][0]["partition"] = json!(0);
    fs::write(&input, wanted.to_string()).unwrap();
    let blocked =
        submit_receipt(inspect_required(root, "inspect-workspace-backup", "pair-second").await);
    assert_eq!(blocked["source_progress"]["status"], "blocked");
    assert_eq!(
        blocked["source_progress"]["positions"][0]["state"],
        "ended_below_threshold"
    );
    assert_eq!(
        blocked["source_progress"]["positions"][0]["high_water"],
        "0"
    );

    let mut clocks = wanted.clone();
    clocks["format_version"] = json!("2");
    clocks["positions"][0]["partition"] = json!(1);
    clocks["watermarks"] = json!([{"source_id":SOURCE,"epoch":"1","min_watermark":{"type":"timestamp_utc","value":"1"}}]);
    for (name, status, observed) in [
        ("pair-first", "waiting", Value::Null),
        (
            "pair-second",
            "ready",
            json!({"type":"timestamp_utc","value":"100"}),
        ),
    ] {
        fs::write(&input, clocks.to_string()).unwrap();
        let before = persisted_bytes(root);
        let result = submit_receipt(inspect_required(root, "inspect-workspace-backup", name).await);
        let progress = &result["source_progress"];
        assert_eq!(progress["requirements_version"], "2");
        assert_eq!(progress["status"], status);
        assert_eq!(
            progress["watermarks"],
            json!([{
                "source_id":SOURCE,"table_id":TABLE,"epoch":"1","min_watermark":{"type":"timestamp_utc","value":"1"},
                "observed_watermark":observed,"source_complete":false,
                "state":if status == "ready" {"reached"} else {"waiting"},
            }])
        );
        assert_eq!(persisted_bytes(root), before);
    }
    let mut released = wanted.clone();
    released["lineage"] = json!({"kind":"released","authority_epoch":REPLACE});
    let mut wrong_epoch = wanted.clone();
    wrong_epoch["positions"][0]["epoch"] = json!("2");
    for (document, expected_code) in [
        (released, "SOURCE_WAIT_LINEAGE_CHANGED"),
        (wrong_epoch, "SOURCE_WAIT_EPOCH_CHANGED"),
    ] {
        fs::write(&input, document.to_string()).unwrap();
        let before = persisted_bytes(root);
        refused(
            inspect_required(root, "inspect-workspace-backup", "pair-second").await,
            expected_code,
        );
        assert_eq!(persisted_bytes(root), before);
    }

    submit_receipt(
        run_cli(
            root,
            &[
                "restore",
                "--package",
                "engine-first",
                "--data-dir",
                "guarded-engine",
            ],
        )
        .await,
    );
    submit_receipt(
        run_cli(
            root,
            &[
                "backup",
                "--data-dir",
                "guarded-engine",
                "--package",
                "guarded-package",
            ],
        )
        .await,
    );
    wanted["positions"][0]["partition"] = json!(1);
    wanted["positions"][0]["min_offset"] = json!("1");
    fs::write(&input, wanted.to_string()).unwrap();
    refused(
        inspect_required(root, "inspect-backup", "guarded-package").await,
        "SOURCE_WAIT_LINEAGE_CHANGED",
    );
    wanted["lineage"] =
        json!({"kind":"guarded","backup_index_sha256":first_engine["index_sha256"]});
    fs::write(&input, wanted.to_string()).unwrap();
    let guarded_bytes = persisted_bytes(root);
    let guarded = submit_receipt(inspect_required(root, "inspect-backup", "guarded-package").await);
    assert_eq!(guarded["instance_id"], original["instance_id"]);
    assert_eq!(guarded["commit"], original["commit"]);
    assert_eq!(guarded["lineage"], wanted["lineage"]);
    assert_eq!(guarded["source_progress"]["status"], "ready");
    assert_eq!(persisted_bytes(root), guarded_bytes);

    assert_released_backup(root, &later, clocks).await;

    let identity = engine_bytes
        .keys()
        .find(|file| file.file_name().is_some_and(|name| name == "IDENTITY"))
        .unwrap();
    for (command, package, path) in [
        ("inspect-backup", "engine-first", identity.clone()),
        (
            "inspect-workspace-backup",
            "pair-second",
            root.join("pair-second/gateway/delivery.sqlite3"),
        ),
    ] {
        let mut changed = fs::read(&path).unwrap();
        *changed.last_mut().unwrap() ^= 1;
        fs::write(path, &changed).unwrap();
        let before = persisted_bytes(root);
        refused(
            run_cli(root, &[command, "--package", package]).await,
            "CORRUPT",
        );
        assert_eq!(persisted_bytes(root), before);
    }
}

async fn assert_released_backup(root: &Path, original: &Value, mut requirements: Value) {
    submit_receipt(
        run_cli(
            root,
            &[
                "restore-workspace",
                "--package",
                "pair-second",
                "--workspace-dir",
                "released",
            ],
        )
        .await,
    );
    let draft = submit_receipt(
        run_cli(
            root,
            &[
                "prepare-workspace-decisions",
                "--workspace-dir",
                "released",
                "--output",
                "decisions.json",
            ],
        )
        .await,
    );
    assert_eq!(draft["decisions"], json!([]));
    let recorded = submit_receipt(
        run_cli(
            root,
            &[
                "record-workspace-decisions",
                "--workspace-dir",
                "released",
                "--decisions",
                "decisions.json",
            ],
        )
        .await,
    );
    let released = submit_receipt(
        run_cli(
            root,
            &[
                "release-workspace",
                "--workspace-dir",
                "released",
                "--receipt-sha256",
                recorded["receipt_sha256"].as_str().unwrap(),
            ],
        )
        .await,
    );
    let package = "pair-released";
    let backup = submit_receipt(
        run_cli(
            root,
            &[
                "backup-workspace",
                "--data-dir",
                "released/engine",
                "--gateway-dir",
                "released/gateway",
                "--package",
                package,
            ],
        )
        .await,
    );
    let input = root.join("requirements.json");
    fs::write(&input, requirements.to_string()).unwrap();
    refused(
        inspect_required(root, "inspect-workspace-backup", package).await,
        "SOURCE_WAIT_LINEAGE_CHANGED",
    );
    let lineage = json!({"kind":"released","authority_epoch":released["authority_epoch"]});
    requirements["lineage"] = lineage.clone();
    fs::write(&input, requirements.to_string()).unwrap();
    let before = persisted_bytes(root);
    let inventory =
        submit_receipt(inspect_required(root, "inspect-workspace-backup", package).await);
    assert_eq!(inventory["instance_id"], original["instance_id"]);
    assert_eq!(inventory["commit"], original["commit"]);
    assert_eq!(inventory["lineage"], lineage);
    assert_eq!(inventory["reports"], original["reports"]);
    assert_eq!(inventory["sources"], original["sources"]);
    assert_eq!(
        inventory["engine_index_sha256"],
        backup["engine"]["index_sha256"]
    );
    assert_ne!(
        inventory["workspace_manifest_sha256"],
        original["workspace_manifest_sha256"]
    );
    assert_eq!(inventory["source_progress"]["status"], "ready");
    assert_eq!(persisted_bytes(root), before);

    requirements["lineage"]["authority_epoch"] = json!(REPLACE);
    fs::write(&input, requirements.to_string()).unwrap();
    let before = persisted_bytes(root);
    refused(
        inspect_required(root, "inspect-workspace-backup", package).await,
        "SOURCE_WAIT_LINEAGE_CHANGED",
    );
    assert_eq!(persisted_bytes(root), before);
}

#[tokio::test]
async fn backup_inventory_refuses_excess_reports_before_writing_a_document() {
    use rowvane_core::{
        Identifier, durable::TableDefinition, limits::Limits, storage::CommitOutcome,
    };
    let options = StoreOptions {
        limits: Limits {
            max_views: 257,
            ..Limits::default()
        },
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let root = &roots.0;
    let mut store = EngineStore::open(root.join("data"), options.clone()).unwrap();
    let definition: TableDefinition = serde_json::from_value(json!({
        "name":"incoming","primary_key_column_id":KEY,"columns":[
            {"column_id":KEY,"name":"id","type":"int64","nullable":false},
        ],
    }))
    .unwrap();
    assert!(matches!(
        store.create_table(Id::new(TABLE).unwrap(), definition),
        CommitOutcome::Committed(_)
    ));
    let register = |store: &mut EngineStore, ordinal: u32| {
        let id = Id::new(&format!("e906e57b-f773-44df-8a90-9112{ordinal:08x}")).unwrap();
        let label = Identifier::new(&format!("Report {ordinal:03}"), true).unwrap();
        assert!(matches!(
            store.register_view(id, label, "SELECT id FROM incoming".into()),
            CommitOutcome::Committed(_)
        ));
    };
    for ordinal in 0..256 {
        register(&mut store, ordinal);
    }
    drop(store);

    let within = package(root, "backup", "within").await;
    let inventory = package(root, "inspect-backup", "within").await;
    assert_eq!(inventory["commit"], within["commit"]);
    assert_eq!(inventory["reports"].as_array().unwrap().len(), 256);
    assert_eq!(inventory["reports"][0]["name"], "Report 000");
    assert_eq!(inventory["reports"][255]["name"], "Report 255");
    assert_eq!(inventory["sources"], json!([]));

    let mut store = EngineStore::open(root.join("data"), options).unwrap();
    register(&mut store, 256);
    drop(store);
    let larger = package(root, "backup", "larger").await;
    let before = persisted_bytes(&root.join("larger"));
    refused(
        run_cli(root, &["inspect-backup", "--package", "larger"]).await,
        "BACKUP_INVENTORY_LIMIT",
    );
    assert_eq!(package(root, "verify-backup", "larger").await, larger);
    assert_eq!(persisted_bytes(&root.join("larger")), before);
}
