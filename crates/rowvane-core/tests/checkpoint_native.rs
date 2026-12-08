mod crash_support;
#[allow(dead_code)]
mod oracle_support;
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;
use crash_support::*;
use rowvane_core::{Value, database::Mutation, durable::*, storage::*};
use sha2::{Digest, Sha256};
use std::{fs, io::Write, path::PathBuf};
use supervisor::{CheckpointPhase as Phase, Supervisor};
fn completed(outcome: CheckpointOutcome) -> CheckpointReport {
    match outcome {
        CheckpointOutcome::Completed(report) => report,
        other => panic!("{other:?}"),
    }
}
fn pause(phase: Phase, cut: u64) -> ! {
    println!(
        "ROWVANE_PHASE {}",
        serde_json::json!({"phase":phase.name(),"commit":cut})
    );
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}
#[test]
fn owned_checkpoint_child() {
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/native-crash-tests")
        .canonicalize()
        .unwrap();
    assert!(root.starts_with(parent));
    assert_eq!(
        fs::read(root.parent().unwrap().join("OWNED_TEST_DIRECTORY")).unwrap(),
        b"rowvane disposable native crash test"
    );
    let phase = Phase::parse(&std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap())
        .expect("enumerated checkpoint point");
    let expected_cut = if root
        .parent()
        .unwrap()
        .join("producer-slot-checkpoint")
        .is_file()
    {
        OLD_COMMIT + 2
    } else if root
        .parent()
        .unwrap()
        .join("lifecycle-checkpoint")
        .is_file()
    {
        LIFECYCLE_REPLACE_CUT
    } else {
        NEW_COMMIT
    };
    let mut store = EngineStore::open(root, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), expected_cut);
    store.set_checkpoint_observer(move |point, state| {
        if Phase::from_point(point) == phase {
            pause(phase, state.commit());
        }
    });
    let report = completed(store.checkpoint());
    assert_eq!(report.cut, expected_cut);
    assert_eq!(report.retired_files, 2);
    assert_eq!(phase, Phase::Response);
    pause(Phase::Response, report.cut);
}

#[test]
fn owned_producer_checkpoint_kills_preserve_the_retired_slot() {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let executable = std::env::current_exe().unwrap();
    let key = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    for phase in [
        Phase::Written,
        Phase::Verified,
        Phase::ManifestReplaced,
        Phase::RootSynchronized,
        Phase::RetiredWal,
        Phase::Response,
    ] {
        let temp = Temp::new();
        fs::write(
            temp.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        fs::write(
            temp.0.join("producer-slot-checkpoint"),
            b"acknowledged retirement",
        )
        .unwrap();
        let root = temp.0.join("db");
        let mut store =
            EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        completed(store.checkpoint());
        let producer = id(PRODUCER);
        let current = store.producer_status(&producer).unwrap();
        let adopted = success(store.apply_producer_slot(ProducerSlotRequest {
            key,
            operation_id: id("11111111-1111-4111-8111-111111111115"),
            expected_commit: DecimalU64::new(OLD_COMMIT),
            action: ProducerSlotAction::Adopt {
                producer_id: producer,
            },
        }));
        completed(store.checkpoint());
        let retire = ProducerSlotRequest {
            key,
            operation_id: id("11111111-1111-4111-8111-111111111116"),
            expected_commit: DecimalU64::new(adopted.commit()),
            action: ProducerSlotAction::Retire {
                last_sequence: DecimalU64::new(current.high_water_sequence),
                last_request_sha256: current.latest_request_sha256,
            },
        };
        let retired = success(store.apply_producer_slot(retire.clone()));
        let before = store.base_snapshot().unwrap();
        drop(store);
        let mut child = Supervisor::launch_controlled(
            &executable,
            &root,
            "owned_checkpoint_child",
            phase.name(),
            retired.commit(),
            &temp.0.join("child-stderr.log"),
        );
        let exit = child.kill_and_wait();
        assert!(!exit.success());
        #[cfg(unix)]
        assert_eq!(exit.signal(), Some(9));
        let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
        assert_eq!(store.base_snapshot().unwrap(), before);
        assert_eq!(store.published_commit(), retired.commit());
        assert_eq!(
            store.checkpoint_generation().checkpoint.commit.get(),
            if phase.manifest_replaced() {
                retired.commit()
            } else {
                adopted.commit()
            }
        );
        assert_eq!(success(store.apply_producer_slot(retire)), retired);
        assert!(
            matches!(store.submit_in_slot(key, 2, request()), CommitOutcome::Rejected(error) if error.code == "PRODUCER_SLOT_VACANT")
        );
    }
}

#[test]
fn owned_generation_checkpoint_kills_keep_the_acknowledged_replacement_and_previous_checkpoint() {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let executable = std::env::current_exe().unwrap();
    for phase in Phase::ALL {
        let temp = Temp::new();
        fs::write(
            temp.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        fs::write(
            temp.0.join("lifecycle-checkpoint"),
            b"acknowledged replacement",
        )
        .unwrap();
        let root = temp.0.join("db");
        let mut store =
            EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        completed(store.checkpoint());
        let creation = success(store.apply_view_lifecycle(lifecycle_build()));
        completed(store.checkpoint());
        let replacement = success(store.apply_view_lifecycle(lifecycle_replace()));
        let base = store.base_snapshot().unwrap();
        drop(store);
        let mut child = Supervisor::launch_controlled(
            &executable,
            &root,
            "owned_checkpoint_child",
            phase.name(),
            LIFECYCLE_REPLACE_CUT,
            &temp.0.join("child-stderr.log"),
        );
        let status = child.kill_and_wait();
        assert!(!status.success());
        #[cfg(unix)]
        assert_eq!(status.signal(), Some(9));
        let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
        assert_eq!(store.published_commit(), LIFECYCLE_REPLACE_CUT);
        assert_lifecycle(&store, 2);
        assert_eq!(store.base_snapshot().unwrap(), base);
        let MetadataRecord::ManifestV3(manifest) = decode_metadata(
            &fs::read(root.join("MANIFEST")).unwrap(),
            MetadataKind::Manifest,
        )
        .unwrap() else {
            panic!("checkpoint authority");
        };
        assert_eq!(
            manifest.checkpoint.commit.get(),
            if phase.manifest_replaced() {
                LIFECYCLE_REPLACE_CUT
            } else {
                LIFECYCLE_BUILD_CUT
            }
        );
        let prior = manifest.previous.unwrap().generation;
        assert!(
            root.join(StorageFile::Checkpoint(prior.checkpoint.commit.get()).relative())
                .is_file()
        );
        assert!(
            root.join(StorageFile::Wal(prior.wal.generation.get()).relative())
                .is_file()
        );
        assert_eq!(
            success(store.apply_view_lifecycle(lifecycle_build())),
            creation
        );
        assert_eq!(
            success(store.apply_view_lifecycle(lifecycle_replace())),
            replacement
        );
    }
    eprintln!(
        "view lifecycle checkpoint native owned SIGKILL boundaries: {}",
        Phase::ALL.len()
    );
}
#[test]
fn owned_checkpoint_sigkill_boundaries_preserve_acknowledged_state_previous_generation_and_progress()
 {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let exe = std::env::current_exe().unwrap();
    let build = format!("{:x}", Sha256::digest(fs::read(&exe).unwrap()));
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    let mut reports = Vec::new();
    for phase in Phase::ALL {
        let temp = Temp::new();
        fs::write(
            temp.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        let root = temp.0.join("db");
        let mut store =
            EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        completed(store.checkpoint());
        assert_eq!(
            success(store.submit(&id(PRODUCER), 2, request())).commit(),
            NEW_COMMIT
        );
        drop(store);
        let mut ledger = fs::File::create(temp.0.join("acknowledged.json")).unwrap();
        ledger.write_all(&serde_json::to_vec(&serde_json::json!({"producer":PRODUCER,"sequence":"2","request":request(),"acknowledged_cut":"7"})).unwrap()).unwrap();
        ledger.sync_all().unwrap();
        drop(ledger);
        let mut child =
            Supervisor::launch_checkpoint(&exe, &root, phase, &temp.0.join("child-stderr.log"));
        let status = child.kill_and_wait();
        #[cfg(unix)]
        assert_eq!(status.signal(), Some(9));
        let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
        assert_oracle(&store, &mut oracle);
        let MetadataRecord::ManifestV3(manifest) = decode_metadata(
            &fs::read(root.join("MANIFEST")).unwrap(),
            MetadataKind::Manifest,
        )
        .unwrap() else {
            panic!("checkpoint authority");
        };
        assert_eq!(
            manifest.checkpoint.commit.get(),
            if phase.manifest_replaced() {
                NEW_COMMIT
            } else {
                OLD_COMMIT
            }
        );
        let previous = manifest.previous.unwrap().generation;
        for role in [
            StorageFile::Checkpoint(previous.checkpoint.commit.get()),
            StorageFile::Wal(previous.wal.generation.get()),
        ] {
            assert!(root.join(role.relative()).is_file());
        }
        assert_eq!(
            success(store.submit(&id(PRODUCER), 2, request())).commit(),
            NEW_COMMIT
        );
        let next = Request {
            schema_versions: Default::default(),
            expected_commit: Some(DecimalU64::new(NEW_COMMIT)),
            operations: vec![Mutation::Upsert {
                table_id: TABLE.into(),
                row: row(3, None),
            }],
        };
        assert_eq!(
            success(store.submit(&id(PRODUCER), 3, next.clone())).commit(),
            8
        );
        let bases = store.base_snapshot().unwrap();
        assert_eq!(bases[0].rows, vec![row(1, Some(20)), row(3, None)]);
        assert_eq!(bases[1].rows, expected_labels(NEW_COMMIT));
        let bag = store.snapshot(VIEW).unwrap().result;
        assert_eq!(
            bag.rows(),
            &std::collections::BTreeMap::from([(
                vec![Value::Int128(Some(1)), Value::Int128(None)],
                1
            )])
        );
        drop(store);
        let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
        assert_eq!(store.published_commit(), 8);
        assert_eq!(store.base_snapshot().unwrap(), bases);
        assert_eq!(store.snapshot(VIEW).unwrap().result, bag);
        assert_eq!(success(store.submit(&id(PRODUCER), 3, next)).commit(), 8);
        reports.push(serde_json::json!({"profile":"checkpoint-native-process-crash","seed":"two-table-retirement-v1","binary_sha256":build,"os":std::env::consts::OS,"architecture":std::env::consts::ARCH,"filesystem":supervisor::filesystem_name(&root),"phase":phase.name(),"acknowledged_cut":"7","recovered_cut":"7","checkpoint_cut":manifest.checkpoint.commit.get().to_string(),"checkpoint_acknowledged":phase==Phase::Response,"oracle":"match","next_mutation_commit":"8","next_sum_is_null":true,"power_loss_validated":false}));
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/checkpoint-artifacts");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(format!("native-{}-{build}.json", std::process::id()));
    fs::write(&path, serde_json::to_vec_pretty(&reports).unwrap()).unwrap();
    eprintln!(
        "checkpoint native owned SIGKILL boundaries:17; report {}",
        path.display()
    );
}
