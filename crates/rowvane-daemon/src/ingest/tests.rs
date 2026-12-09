use super::*;
use crate::supervisor::{Phase, Supervisor};
use rowvane_core::{
    DataType, Identifier, Value as Scalar,
    durable::{SourceChange, SourceEvent, TableDefinition},
    storage::CommitPoint,
};
use std::{
    fs,
    io::Write,
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::PathBuf,
};

const OWNED: &[u8] = b"rowvane disposable file import crash test";

fn test_parent() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/native-crash-tests")
}

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> (Self, Manifest) {
        let parent = test_parent();
        fs::create_dir_all(&parent).unwrap();
        let path = parent.join(format!("import-{}", crate::session::random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(path.join("progress"))
            .unwrap();
        fs::write(path.join("OWNED_TEST_DIRECTORY"), OWNED).unwrap();
        let mut store = EngineStore::initialize(
            path.join("data"),
            Id::new("a85f0c7b-33d0-49af-a005-34eb6a4627bf").unwrap(),
            StoreOptions::default(),
        )
        .unwrap();
        let key = Id::new("f4bbec36-f8ac-4ee8-b87f-f21eddd4eda0").unwrap();
        let table_id = Id::new("ac1aee7b-9774-4020-8b61-97beaada3189").unwrap();
        let source = Id::new("72b03700-d9f4-44d3-8c45-8453e714f085").unwrap();
        let columns = vec![StoredColumn {
            column_id: key.clone(),
            name: Identifier::new("id", false).unwrap(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        committed(store.create_table(
            table_id.clone(),
            TableDefinition {
                name: Identifier::new("facts", false).unwrap(),
                primary_key_column_id: key.clone(),
                columns: columns.clone(),
            },
        ))
        .unwrap();
        committed(store.register_source(
            source.clone(),
            SourceDefinition {
                table_id: table_id.clone(),
                partitions: 1,
                mode: SourceMode::Versioned,
                retention: SourceRetention::KeepRows,
            },
        ))
        .unwrap();
        let mut bytes = Vec::new();
        for (revision, change) in [
            (
                1,
                SourceChange::Upsert {
                    row: vec![Scalar::Int64(Some(1))],
                },
            ),
            (
                1,
                SourceChange::Upsert {
                    row: vec![Scalar::Int64(Some(1))],
                },
            ),
            (
                2,
                SourceChange::Delete {
                    key: Scalar::Int64(Some(1)),
                },
            ),
        ] {
            serde_json::to_writer(
                &mut bytes,
                &SourceEvent {
                    revision: Some(DecimalU64::new(revision)),
                    change,
                },
            )
            .unwrap();
            bytes.push(b'\n');
        }
        fs::write(path.join("input.ndjson"), &bytes).unwrap();
        let manifest = Manifest {
            format_version: "1".into(),
            source_id: source,
            table_id,
            epoch: DecimalU64::new(1),
            schema_version: None,
            partitions: 1,
            partition: 0,
            mode: SourceMode::Versioned,
            retention: None,
            format: Encoding::Ndjson,
            file_sha256: format!("{:x}", Sha256::digest(&bytes)),
            primary_key_column_id: key,
            columns,
            transaction_rows: Some(vec![2, 1]),
        };
        fs::write(
            path.join("manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        (Self(path), manifest)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("preserved source import fixture at {}", self.0.display());
        } else {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

#[tokio::test]
async fn live_import_recovers_a_committed_cold_batch_above_the_current_operation_limit() {
    use crate::{
        Server,
        client_submit::{Client, open_private_directory, read_session},
    };
    use std::time::Duration;

    let (fixture, manifest) = Fixture::new();
    let data = fixture.0.join("data");
    let runtime = fixture.0.join("runtime");
    fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
    let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    let input_path = fixture.0.join("input.ndjson");
    let input = fs::read(&input_path).unwrap();
    let manifest_path = fixture.0.join("manifest.json");
    let table = store.current_table_definition(&manifest.table_id).unwrap();
    let runtime_fd = open_private_directory(&runtime).unwrap();
    let progress_file = ProgressFile::in_runtime(&runtime_fd, &manifest.source_id, 0).unwrap();
    let (mut progress, _) =
        load_progress(&manifest, &progress_file, store.instance_id().clone(), None).unwrap();
    let mut transactions = Transactions::new(
        &manifest,
        Records::new(&input, Encoding::Ndjson, table.schema().unwrap()).unwrap(),
    );
    let first = transactions.next(None).unwrap().unwrap();
    assert_eq!(first.request.events.len(), 2);
    stage(&progress_file, &mut progress, &first.position).unwrap();
    let DurableReceipt::Source(retained) = committed(store.submit_source(first.request)).unwrap()
    else {
        panic!("missing cold receipt")
    };
    let committed_cut = store.published_commit();
    drop(progress_file);
    drop(store);

    let mut options = StoreOptions::default();
    options.limits.max_batch_ops = 1;
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &data,
        &runtime,
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let job = tokio::spawn(server.run(async {
        let _ = shutdown.await;
    }));
    let client = Client::new(read_session(&runtime_fd).unwrap()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match client.checked_get::<Value>("/api/v1/status").await {
                Ok(_) => break,
                Err(error) if error.code == "NOT_READY" => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(retained.offset.get(), 1);
    let fresh = live::run(&runtime, &manifest_path, &input_path)
        .await
        .unwrap();
    assert_eq!(fresh["high_water"], "2");
    assert_eq!(fresh["published_commit"], (committed_cut + 1).to_string());
    assert_eq!(
        live::run(&runtime, &manifest_path, &input_path)
            .await
            .unwrap(),
        fresh
    );
    stop.send(()).unwrap();
    job.await.unwrap().unwrap();
}

#[test]
fn imported_requests_use_the_table_schema_version() {
    let (fixture, mut manifest) = Fixture::new();
    let data = fixture.0.join("data");
    let progress = ProgressFile::open(&fixture.0.join("progress"), &data).unwrap();
    let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    let column = StoredColumn {
        column_id: Id::new("77660000-0000-4000-8000-000000000027").unwrap(),
        name: Identifier::new("paid", false).unwrap(),
        data_type: DataType::Bool,
        nullable: false,
    };
    committed(
        store.apply_schema_migration(rowvane_core::durable::AddColumnRequest {
            operation_id: Id::new("77660000-0000-4000-8000-000000000028").unwrap(),
            table_id: manifest.table_id.clone(),
            expected_schema_version: DecimalU64::new(1),
            column: column.clone(),
            default: Some(Scalar::Bool(Some(false))),
        }),
    )
    .unwrap();
    let original = fs::read(fixture.0.join("input.ndjson")).unwrap();
    assert_eq!(
        import(&mut store, &manifest, &original, &progress)
            .unwrap_err()
            .code,
        "SCHEMA_VERSION_STALE"
    );
    manifest.schema_version = Some(DecimalU64::new(2));
    manifest.columns.push(column);
    let mut updated = Vec::new();
    for line in original
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let mut event: serde_json::Value = serde_json::from_slice(line).unwrap();
        if let Some(row) = event
            .get_mut("change")
            .and_then(|change| change.get_mut("row"))
            .and_then(serde_json::Value::as_array_mut)
        {
            row.push(json!({"type":"bool","value":true}));
        }
        serde_json::to_writer(&mut updated, &event).unwrap();
        updated.push(b'\n');
    }
    manifest.file_sha256 = format!("{:x}", Sha256::digest(&updated));
    let imported = import(&mut store, &manifest, &updated, &progress).unwrap();
    assert_eq!(imported["high_water"], "2");
    assert_eq!(
        store
            .source_status(&manifest.source_id, 0)
            .unwrap()
            .schema_version,
        Some(DecimalU64::new(2))
    );
    assert_eq!(
        import(&mut store, &manifest, &updated, &progress).unwrap(),
        imported
    );
}

#[test]
fn import_child() {
    let Some(data) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let data = PathBuf::from(data).canonicalize().unwrap();
    assert!(data.starts_with(test_parent().canonicalize().unwrap()));
    let root = data.parent().unwrap();
    assert_eq!(fs::read(root.join("OWNED_TEST_DIRECTORY")).unwrap(), OWNED);
    let phase = Phase::parse(&std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap()).unwrap();
    let progress = ProgressFile::open(&root.join("progress"), &data).unwrap();
    let manifest = decode(&fs::read(root.join("manifest.json")).unwrap()).unwrap();
    let input = fs::read(root.join("input.ndjson")).unwrap();
    let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    store.set_observer(move |point, state| {
        if matches!(
            (phase, point),
            (Phase::BeforeAppend, CommitPoint::BeforeAppend)
                | (Phase::Synchronized, CommitPoint::Synchronized)
                | (Phase::Published, CommitPoint::Published)
        ) {
            println!(
                "ROWVANE_PHASE {}",
                json!({"phase":phase.name(),"commit":state.commit()})
            );
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::park();
            }
        }
    });
    import(&mut store, &manifest, &input, &progress).unwrap();
    panic!("owned process should pause before recording the local receipt");
}

#[test]
fn native_import_retries_an_exact_pending_batch_after_kill() {
    let executable = std::env::current_exe().unwrap();
    for phase in [Phase::BeforeAppend, Phase::Synchronized, Phase::Published] {
        let (fixture, manifest) = Fixture::new();
        let root = &fixture.0;
        let data = root.join("data");
        let observed_cut = 2 + u64::from(phase == Phase::Published);
        let mut child = Supervisor::launch_controlled(
            &executable,
            &data,
            "ingest::tests::import_child",
            phase.name(),
            observed_cut,
            &root.join("stderr"),
        );
        assert_eq!(child.kill_and_wait().signal(), Some(9));
        let progress_dir = root.join("progress");
        let local: Progress =
            decode(&fs::read(progress_dir.join("progress.json")).unwrap()).unwrap();
        let pending = local.pending.as_ref().unwrap();
        assert_eq!(pending.offset.get(), 1);
        assert!(local.confirmed.is_none());
        let store = EngineStore::open(&data, StoreOptions::default()).unwrap();
        let status = store.source_status(&manifest.source_id, 0).unwrap();
        if phase == Phase::BeforeAppend {
            assert_eq!(status.high_water.get(), 0);
        } else {
            assert_eq!(status.high_water.get(), 1);
            assert_eq!(
                status.latest_request_sha256.as_deref(),
                Some(pending.request_sha256.as_str())
            );
        }
        drop(store);
        let resume = |max_batch_ops| {
            let mut options = StoreOptions::default();
            options.limits.max_batch_ops = max_batch_ops;
            run(
                &data,
                &root.join("manifest.json"),
                &root.join("input.ndjson"),
                &progress_dir,
                options,
            )
        };
        let result = resume(if phase == Phase::BeforeAppend { 2 } else { 1 }).unwrap();
        assert_eq!(result["high_water"], "2");
        assert_eq!(result["published_commit"], "4");
        assert_eq!(resume(1).unwrap(), result);
        let store = EngineStore::open(&data, StoreOptions::default()).unwrap();
        assert!(
            store
                .database()
                .table_rows(manifest.table_id.as_str())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .source_status(&manifest.source_id, 0)
                .unwrap()
                .high_water
                .get(),
            2
        );
    }
}
