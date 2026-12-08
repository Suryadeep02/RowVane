mod crash_support;
mod oracle_support;
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;
use crash_support::*;
use rowvane_core::{
    DataType, Identifier, Value, checkpoint::*, database::Mutation, durable::*, storage::*,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
fn name(value: &str) -> Identifier {
    Identifier::new(value, false).unwrap()
}
fn amount(key: i64) -> Option<i64> {
    (key % 7 != 0).then_some(key % 101 - 50)
}
fn setup(root: &std::path::Path, rows: i64, config: StoreOptions) -> (EngineStore, u64) {
    let mut store = EngineStore::initialize(root, id(INSTANCE), config).unwrap();
    success(store.create_table(id(TABLE), definition()));
    let key = id("cccccccc-cccc-4ccc-8ccc-cccccccccccc");
    success(store.create_table(
        id(LABELS),
        TableDefinition {
            name: name("labels"),
            primary_key_column_id: key.clone(),
            columns: vec![StoredColumn {
                column_id: key,
                name: name("id"),
                data_type: DataType::Int64,
                nullable: false,
            }],
        },
    ));
    success(store.register_view(id(VIEW), name("totals"), JOIN_SQL.into()));
    success(store.register_view(
        id(BASE_VIEW),
        name("all_facts"),
        "SELECT id, amount FROM facts".into(),
    ));
    success(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "synthetic-checkpoint-measurement".into(),
        },
    ));
    let mut sequence = 0;
    for start in (1..=rows).step_by(500) {
        let mut operations = Vec::new();
        for key in start..(start + 500).min(rows + 1) {
            operations.push(Mutation::Insert {
                table_id: TABLE.into(),
                row: row(key, amount(key)),
            });
            if key % 2 == 0 {
                operations.push(Mutation::Insert {
                    table_id: LABELS.into(),
                    row: vec![Value::Int64(Some(key))],
                });
            }
        }
        sequence += 1;
        success(store.submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations,
            },
        ));
    }
    (store, sequence)
}
fn verify(store: &EngineStore, rows: i64, oracle: &mut oracle_support::OracleClient) {
    let base = store.base_snapshot().unwrap();
    assert_eq!(
        base[0].rows,
        (1..=rows)
            .map(|key| row(key, amount(key)))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        base[1].rows,
        (1..=rows)
            .filter(|key| key % 2 == 0)
            .map(|key| vec![Value::Int64(Some(key))])
            .collect::<Vec<_>>()
    );
    let sum: i128 = (1..=rows)
        .filter(|key| key % 2 == 0)
        .filter_map(amount)
        .map(i128::from)
        .sum();
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows(),
        &std::collections::BTreeMap::from([(
            vec![
                Value::Int128(Some(i128::from(rows / 2))),
                Value::Int128(Some(sum))
            ],
            1
        )])
    );
    let response = oracle.exchange(&serde_json::json!({"tables":base,"queries":[{"id":VIEW,"sql":JOIN_SQL,"types":["int128","int128"]},{"id":BASE_VIEW,"sql":"SELECT id, amount FROM facts","types":["int64","int64"]}]})).unwrap();
    assert_eq!(response["outcome"], "ok");
    for result in response["results"].as_array().unwrap() {
        let bag = result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|wire| {
                (
                    serde_json::from_value::<rowvane_core::Row>(wire["values"].clone()).unwrap(),
                    wire["multiplicity"]
                        .as_str()
                        .unwrap()
                        .parse::<i128>()
                        .unwrap(),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            store
                .snapshot(result["id"].as_str().unwrap())
                .unwrap()
                .result
                .rows(),
            &bag
        );
    }
}
#[test]
fn checkpoint_pause_bytes_and_zero_replay_are_measured_on_fixed_synthetic_workloads() {
    let extended = std::env::var_os("ROWVANE_CHECKPOINT_MEASURE").is_some();
    let workloads = if extended {
        vec![1000, 10000]
    } else {
        vec![32]
    };
    let repetitions = if extended { 3 } else { 1 };
    let exe = std::env::current_exe().unwrap();
    let build = format!("{:x}", Sha256::digest(fs::read(exe).unwrap()));
    let rust = std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .unwrap();
    assert!(rust.status.success());
    let rust = String::from_utf8(rust.stdout).unwrap();
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    oracle.set_timeout(Duration::from_secs(30));
    let mut reports = Vec::new();
    for rows in workloads {
        let temp = Temp::new();
        let root = temp.0.join("db");
        let config = StoreOptions {
            checkpoint_wal_bytes: 0,
            checkpoint_commits: 0,
            ..StoreOptions::default()
        };
        let (mut store, mut sequence) = setup(&root, rows, config.clone());
        drop(store);
        let wal_started = Instant::now();
        store = EngineStore::open(&root, config.clone()).unwrap();
        let wal_startup = wal_started.elapsed().as_nanos();
        let wal_frames = store.recovery_report().replayed_frames;
        verify(&store, rows, &mut oracle);
        for repetition in 1..=repetitions {
            let captured = Arc::new(Mutex::new(None));
            let capture = captured.clone();
            let submitted = Instant::now();
            store.set_observer(move |point, state| {
                if point == CommitPoint::Published {
                    let through_publication = submitted.elapsed().as_nanos();
                    *capture.lock().unwrap() = Some((
                        through_publication,
                        measure_checkpoint(&id(INSTANCE), state, CheckpointBudget::default())
                            .unwrap(),
                    ));
                }
            });
            sequence += 1;
            success(store.submit(
                &id(PRODUCER),
                sequence,
                Request {
                    schema_versions: Default::default(),
                    expected_commit: None,
                    operations: vec![],
                },
            ));
            let (admission, measured) = captured
                .lock()
                .unwrap()
                .take()
                .expect("published-root sizing");
            let started = Instant::now();
            let report = match store.checkpoint() {
                CheckpointOutcome::Completed(report) => report,
                other => panic!("{other:?}"),
            };
            let wall = started.elapsed().as_nanos();
            assert!(!report.already_current);
            assert!(report.pause_nanos > 0 && report.pause_nanos <= wall);
            assert_eq!(report.bytes, measured.bytes);
            assert_eq!(report.logical_sha256, measured.logical_sha256);
            assert_eq!(report.derived_sha256, measured.derived_sha256);
            assert_eq!(
                report.bytes,
                fs::metadata(root.join(StorageFile::Checkpoint(report.cut).relative()))
                    .unwrap()
                    .len()
            );
            drop(store);
            let started = Instant::now();
            store = EngineStore::open(&root, config.clone()).unwrap();
            let startup = started.elapsed().as_nanos();
            assert_eq!(store.published_commit(), report.cut);
            assert_eq!(store.recovery_report().replayed_frames, 0);
            assert_eq!(
                store
                    .producer_status(&id(PRODUCER))
                    .unwrap()
                    .high_water_sequence,
                sequence
            );
            verify(&store, rows, &mut oracle);
            eprintln!(
                "checkpoint sample facts={rows} repetition={repetition} bytes={} pause_ns={} startup_ns={} replayed=0",
                report.bytes, report.pause_nanos, startup
            );
            reports.push(serde_json::json!({"profile":"checkpoint-synchronous-pause","extended":extended,"seed":"facts-v1-amount-null-mod7-or-mod101-minus50-labels-even","fact_rows":rows,"label_rows":rows/2,"total_base_rows":rows+rows/2,"schema":{"facts":["id INT64 PRIMARY KEY","amount INT64 NULL"],"labels":["id INT64 PRIMARY KEY"]},"views":[JOIN_SQL,"SELECT id, amount FROM facts"],"repetition":repetition,"binary_sha256":build,"rustc":rust.trim(),"build_profile":if cfg!(debug_assertions) {"debug"} else {"release"},"os":std::env::consts::OS,"architecture":std::env::consts::ARCH,"filesystem":supervisor::filesystem_name(&root),"limits":{"state_bytes":config.limits.max_state_bytes,"staged_bytes":config.limits.max_staged_bytes,"payload_bytes":config.max_payload_bytes,"wal_bytes":config.max_wal_bytes,"minimum_free_bytes":config.minimum_free_bytes,"checkpoint_wal_bytes":0,"checkpoint_commits":0},"cut":report.cut.to_string(),"checkpoint_bytes":report.bytes,"pause_nanos":report.pause_nanos.to_string(),"outer_call_nanos":wall.to_string(),"startup_nanos":startup.to_string(),"empty_commit_through_publication_nanos":admission.to_string(),"wal_only_startup_nanos":wal_startup.to_string(),"wal_only_replayed_frames":wal_frames,"replayed_frames":0,"reconstruction_work":store.recovery_report().checkpoint_work,"retired_files":report.retired_files,"oracle":"match","power_loss_validated":false,"production_performance_claim":false}));
        }
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/checkpoint-artifacts");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(format!("measure-{}-{build}.json", std::process::id()));
    fs::write(&path, serde_json::to_vec_pretty(&reports).unwrap()).unwrap();
    eprintln!("checkpoint measurement report {}", path.display());
}
