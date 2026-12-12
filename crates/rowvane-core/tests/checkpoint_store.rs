mod checkpoint_support;
mod crash_support;
#[allow(dead_code)]
mod oracle_support;
mod storage_support;
use crash_support::*;
use rowvane_core::{durable::*, storage::*};
use std::{
    io::{Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use storage_support::ModelFs;

fn completed(outcome: CheckpointOutcome) -> CheckpointReport {
    match outcome {
        CheckpointOutcome::Completed(report) => report,
        other => panic!("checkpoint did not complete: {other:?}"),
    }
}

#[test]
fn result_totals_reopen_with_duplicate_rows_and_stay_pinned_through_retraction() {
    use rowvane_core::{Identifier, Value, database::Mutation};

    let temp = Temp::new();
    let mut store =
        EngineStore::initialize(&temp.0, id(INSTANCE), StoreOptions::default()).unwrap();
    success(store.create_table(id(TABLE), definition()));
    success(store.register_view(
        id(VIEW),
        Identifier::new("report", false).unwrap(),
        "SELECT amount FROM facts".into(),
    ));
    success(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "writer".into(),
        },
    ));
    let submit = |store: &mut EngineStore, sequence, operations| {
        success(store.submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations,
            },
        ));
    };
    submit(
        &mut store,
        1,
        (0..69)
            .map(|key| Mutation::Insert {
                table_id: TABLE.into(),
                row: row(key, (key != 0).then_some(7)),
            })
            .collect(),
    );
    let old = store.snapshot(VIEW).unwrap().result;
    assert_eq!(old.rows().len(), 2);
    let sum = |result: &rowvane_core::bag::Relation| {
        result
            .rows()
            .values()
            .map(|&value| value as u128)
            .sum::<u128>()
    };
    assert_eq!(old.total_multiplicity().unwrap(), sum(&old));
    completed(store.checkpoint());
    drop(store);
    let mut recovered = EngineStore::open(&temp.0, StoreOptions::default()).unwrap();
    let reopened = recovered.snapshot(VIEW).unwrap().result;
    assert_eq!(reopened, old);
    assert_eq!(reopened.total_multiplicity().unwrap(), 69);
    submit(
        &mut recovered,
        2,
        vec![Mutation::Delete {
            table_id: TABLE.into(),
            key: Value::Int64(Some(4)),
        }],
    );
    let changed = recovered.snapshot(VIEW).unwrap().result;
    assert_eq!(changed.rows().len(), 2);
    assert_eq!(changed.total_multiplicity().unwrap(), 68);
    assert_eq!(changed.total_multiplicity().unwrap(), sum(&changed));
    assert_eq!(reopened.total_multiplicity().unwrap(), 69);
}

#[test]
fn aggregate_and_join_history_reopens_at_the_established_budgets() {
    use rowvane_core::{Identifier, database::Mutation};

    for (sql, staged_bytes, result_rows) in [
        (
            "SELECT COUNT(DISTINCT amount) AS amount_count FROM facts",
            13_038_280,
            1,
        ),
        (
            "SELECT id, COUNT(DISTINCT amount) AS amount_count FROM facts GROUP BY id",
            13_531_952,
            500,
        ),
        (
            "SELECT facts.id FROM facts JOIN labels ON facts.id = labels.id",
            13_016_668,
            0,
        ),
    ] {
        let temp = Temp::new();
        let mut options = StoreOptions {
            checkpoint_commits: 0,
            checkpoint_wal_bytes: 0,
            ..StoreOptions::default()
        };
        options.limits.max_staged_bytes = staged_bytes;
        if result_rows == 1 {
            options.limits.max_state_bytes = 269_515;
        }
        let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), options.clone()).unwrap();
        success(store.create_table(id(TABLE), definition()));
        if result_rows == 0 {
            let mut labels = definition();
            labels.name = Identifier::new("labels", false).unwrap();
            success(store.create_table(id(LABELS), labels));
        }
        success(store.register_view(
            id(VIEW),
            Identifier::new("report", false).unwrap(),
            sql.into(),
        ));
        success(store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "writer".into(),
            },
        ));
        let request = Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: (0..500)
                .map(|key| Mutation::Insert {
                    table_id: TABLE.into(),
                    row: row(key, Some(key)),
                })
                .collect(),
        };
        let receipt = success(store.submit(&id(PRODUCER), 1, request.clone()));
        let expected = store.snapshot(VIEW).unwrap();
        assert_eq!(expected.result.rows().len(), result_rows);
        drop(store);

        let mut recovered = EngineStore::open(&temp.0, options).unwrap();
        assert_eq!(recovered.snapshot(VIEW).unwrap(), expected);
        assert_eq!(
            success(recovered.submit(&id(PRODUCER), 1, request)),
            receipt
        );
        if result_rows == 1 {
            drop(recovered);
            let mut store = EngineStore::open(&temp.0, StoreOptions::default()).unwrap();
            assert_eq!(completed(store.checkpoint()).cut, receipt.commit());
            drop(store);
            let mut options = StoreOptions::default();
            options.limits.max_state_bytes = 269_443;
            let recovered = EngineStore::open(&temp.0, options).unwrap();
            assert_eq!(recovered.snapshot(VIEW).unwrap(), expected);
        }
    }
}

#[test]
fn singleton_operator_corrections_replay_after_a_checkpoint_at_the_original_budget() {
    use rowvane_core::{DataType, Identifier, Value, database::Mutation};

    for (sql, staged_bytes, joins, moves_key) in [
        (
            "SELECT facts.id FROM facts JOIN labels ON facts.id = labels.id",
            613_764,
            true,
            false,
        ),
        (
            "SELECT id, COUNT(DISTINCT amount) AS amount_count FROM facts GROUP BY id",
            629_017,
            false,
            false,
        ),
        (
            "SELECT id, MAX(amount) AS top FROM facts GROUP BY id",
            680_086,
            false,
            false,
        ),
        (
            "SELECT facts.id FROM facts JOIN labels ON facts.id = labels.id",
            625_237,
            true,
            true,
        ),
    ] {
        let temp = Temp::new();
        let mut options = StoreOptions {
            checkpoint_commits: 0,
            checkpoint_wal_bytes: 0,
            ..StoreOptions::default()
        };
        options.limits.max_staged_bytes = staged_bytes;
        let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), options.clone()).unwrap();
        let mut schema = definition();
        schema.columns[1].data_type = DataType::Text;
        success(store.create_table(id(TABLE), schema));
        if joins {
            let mut labels = definition();
            labels.name = Identifier::new("labels", false).unwrap();
            success(store.create_table(id(LABELS), labels));
        }
        success(store.register_view(
            id(VIEW),
            Identifier::new("report", false).unwrap(),
            sql.into(),
        ));
        success(store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "writer".into(),
            },
        ));
        let request = |amount| Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: vec![Mutation::Upsert {
                table_id: TABLE.into(),
                row: vec![Value::Int64(Some(0)), Value::Text(Some(amount))],
            }],
        };
        success(store.submit(&id(PRODUCER), 1, request("a".into())));
        let checkpoint = completed(store.checkpoint());
        let correction = if moves_key {
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations: vec![
                    Mutation::Delete {
                        table_id: TABLE.into(),
                        key: Value::Int64(Some(0)),
                    },
                    Mutation::Insert {
                        table_id: TABLE.into(),
                        row: vec![Value::Int64(Some(1)), Value::Text(Some("b".repeat(16_384)))],
                    },
                ],
            }
        } else {
            request("b".repeat(16_384))
        };
        let receipt = success(store.submit(&id(PRODUCER), 2, correction.clone()));
        let expected = store.snapshot(VIEW).unwrap();
        assert_eq!(receipt.commit(), checkpoint.cut + 1);
        drop(store);

        let mut recovered = EngineStore::open(&temp.0, options).unwrap();
        assert_eq!(recovered.recovery_report().replayed_frames, 1);
        assert_eq!(recovered.snapshot(VIEW).unwrap(), expected);
        assert_eq!(
            success(recovered.submit(&id(PRODUCER), 2, correction)),
            receipt
        );
    }
}

#[test]
fn projected_history_reopens_at_the_established_wal_and_checkpoint_budgets() {
    use rowvane_core::{Identifier, Value, database::Mutation};

    let temp = Temp::new();
    let mut options = StoreOptions {
        checkpoint_commits: 0,
        checkpoint_wal_bytes: 0,
        ..StoreOptions::default()
    };
    options.limits.max_state_bytes = 36_000;
    options.limits.max_staged_bytes = 1_220_000;
    let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), options.clone()).unwrap();
    let mut schema = definition();
    schema.columns.truncate(1);
    success(store.create_table(id(TABLE), schema));
    success(store.register_view(
        id(VIEW),
        Identifier::new("fact_ids", false).unwrap(),
        "SELECT id FROM facts".into(),
    ));
    success(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "synthetic".into(),
        },
    ));
    let request = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: (0..64)
            .map(|key| Mutation::Insert {
                table_id: TABLE.into(),
                row: vec![Value::Int64(Some(key))],
            })
            .collect(),
    };
    let receipt = success(store.submit(&id(PRODUCER), 1, request.clone()));
    let expected = store.snapshot(VIEW).unwrap();
    drop(store);

    let mut store = EngineStore::open(&temp.0, options.clone()).unwrap();
    assert_eq!(store.snapshot(VIEW).unwrap(), expected);
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request.clone())),
        receipt
    );
    drop(store);

    options.limits.max_state_bytes = 44_000;
    let mut store = EngineStore::open(&temp.0, options.clone()).unwrap();
    assert_eq!(completed(store.checkpoint()).cut, receipt.commit());
    drop(store);
    let mut recovered = EngineStore::open(&temp.0, options).unwrap();
    assert_eq!(recovered.snapshot(VIEW).unwrap(), expected);
    assert_eq!(
        success(recovered.submit(&id(PRODUCER), 1, request)),
        receipt
    );
}

#[test]
fn checkpoint_repacking_keeps_a_narrow_wal_tail_within_its_staging_budget() {
    use rowvane_core::{DataType, Value, database::Mutation};

    let temp = Temp::new();
    let mut options = StoreOptions::default();
    options.limits.max_staged_bytes = 950_000;
    let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), options.clone()).unwrap();
    let mut schema = definition();
    schema.columns[1].data_type = DataType::Text;
    success(store.create_table(id(TABLE), schema));
    success(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "writer".into(),
        },
    ));
    let mut sequence = 0;
    let upsert = |key, text: &str| Mutation::Upsert {
        table_id: TABLE.into(),
        row: vec![Value::Int64(Some(key)), Value::Text(Some(text.into()))],
    };
    let mut submit = |store: &mut EngineStore, operation| {
        sequence += 1;
        success(store.submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations: vec![operation],
            },
        ))
    };
    for key in 0..=96 {
        submit(&mut store, upsert(key, "light"));
    }
    // Leave three nonempty leaves that the checkpoint repacks as one.
    for key in (21..32).chain(53..64).chain(86..97) {
        submit(
            &mut store,
            Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Int64(Some(key)),
            },
        );
    }
    let payload = "x".repeat(16_384);
    for key in (0..21).chain(32..53).chain(64..85) {
        submit(&mut store, upsert(key, &payload));
    }
    let checkpoint = completed(store.checkpoint());
    let operation = upsert(85, "changed light");
    let receipt = submit(&mut store, operation.clone());
    assert_eq!(receipt.commit(), checkpoint.cut + 1);
    let snapshot = store.base_snapshot().unwrap();
    drop(store);

    let mut store = EngineStore::open(&temp.0, options).unwrap();
    assert_eq!(store.base_snapshot().unwrap(), snapshot);
    assert_eq!(store.recovery_report().replayed_frames, 1);
    assert_eq!(
        success(store.submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations: vec![operation],
            }
        )),
        receipt
    );
}

#[test]
fn checkpoint_then_tail_restart_preserves_bases_results_original_receipts_and_retry() {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    populate(&mut store);
    let original = store.base_snapshot().unwrap();
    let report = completed(store.checkpoint());
    assert_eq!(report.cut, OLD_COMMIT);
    assert_eq!(report.generation, 2);
    assert!(!report.already_current);
    assert_eq!(store.base_snapshot().unwrap(), original);
    assert_cut(&store);
    let before = disk.trace();
    assert!(completed(store.checkpoint()).already_current);
    assert_eq!(disk.trace(), before, "unchanged-cut retry performed I/O");
    assert_eq!(
        success(store.create_table(id(TABLE), definition())).commit(),
        1
    );
    assert_eq!(
        success(store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "crash-writer".into()
            }
        ))
        .commit(),
        5
    );
    assert_eq!(
        success(store.submit(&id(PRODUCER), 2, request())).commit(),
        NEW_COMMIT
    );
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_cut(&store);
    assert_eq!(store.recovery_report().replayed_frames, 1);
    let before = disk.trace();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 2, request())).commit(),
        NEW_COMMIT
    );
    assert_eq!(disk.trace(), before);
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    assert_oracle(&store, &mut oracle);
    completed(store.checkpoint());
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.recovery_report().replayed_frames, 0);
    assert_oracle(&store, &mut oracle);
    assert_eq!(
        success(store.submit(&id(PRODUCER), 2, request())).commit(),
        NEW_COMMIT
    );
}

#[test]
fn immutable_owner_readonly_metadata_and_checkpoint_are_readable_on_native_reopen() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let temp = Temp::new();
    let mut store =
        EngineStore::initialize(&temp.0, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    completed(store.checkpoint());
    drop(store);
    for path in [
        temp.0.join("IDENTITY"),
        temp.0.join("MANIFEST"),
        temp.0.join(StorageFile::Checkpoint(OLD_COMMIT).relative()),
    ] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o400)).unwrap();
    }
    let mut store = EngineStore::open(&temp.0, StoreOptions::default()).unwrap();
    assert_cut(&store);
    success(store.submit(&id(PRODUCER), 2, request()));
    assert_cut(&store);
    completed(store.checkpoint());
}

fn prepared() -> (ModelFs, EngineStore<ModelFs>) {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    populate(&mut store);
    (disk, store)
}
#[test]
fn checkpoint_publication_rereads_then_syncs_each_authority_dependency_before_manifest() {
    let (disk, mut store) = prepared();
    let phases = Arc::new(Mutex::new(Vec::new()));
    let seen = phases.clone();
    store.set_checkpoint_observer(move |point, state| {
        assert_eq!(state.commit(), OLD_COMMIT);
        assert_eq!(
            state.database().base_snapshot().unwrap()[0].rows,
            expected_rows(OLD_COMMIT)
        );
        seen.lock().unwrap().push(point);
    });
    let start = disk.trace().len();
    let report = completed(store.checkpoint());
    assert!(report.pause_nanos > 0);
    assert_eq!(
        phases.lock().unwrap().as_slice(),
        &[
            CheckpointPoint::Frozen,
            CheckpointPoint::CheckpointWritten,
            CheckpointPoint::CheckpointVerified,
            CheckpointPoint::CheckpointSynchronized,
            CheckpointPoint::CheckpointRenamed,
            CheckpointPoint::CheckpointsSynchronized,
            CheckpointPoint::WalSynchronized,
            CheckpointPoint::WalDirectorySynchronized,
            CheckpointPoint::ManifestSynchronized,
            CheckpointPoint::ManifestReplaced,
            CheckpointPoint::RootSynchronized,
            CheckpointPoint::WriterSwitched,
        ]
    );
    let trace = disk.trace()[start..].to_vec();
    let cp = StorageFile::CheckpointAttempt {
        cut: OLD_COMMIT,
        slot: 0,
    }
    .relative();
    let required = [
        format!("after:read:{cp}"),
        format!("after:sync:{cp}"),
        "after:rename:CheckpointAttempt { cut: 6, slot: 0 }->Checkpoint(6)".into(),
        "after:sync-dir:Checkpoints".into(),
        format!("after:sync:{}", StorageFile::Wal(2).relative()),
        "after:sync-dir:Wal".into(),
        format!(
            "after:sync:{}",
            StorageFile::ManifestAttempt {
                generation: 2,
                slot: 0
            }
            .relative()
        ),
        "after:rename:ManifestAttempt { generation: 2, slot: 0 }->Manifest".into(),
        "after:sync-dir:Root".into(),
    ];
    let positions = required
        .iter()
        .map(|needle| {
            trace
                .iter()
                .position(|point| point == needle)
                .unwrap_or_else(|| panic!("missing {needle}: {trace:?}"))
        })
        .collect::<Vec<_>>();
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
    let files = disk.files();
    assert_eq!(
        report.bytes,
        files[&StorageFile::Checkpoint(OLD_COMMIT).relative()].len() as u64
    );
    assert!(files.contains_key(&StorageFile::Checkpoint(0).relative()));
    assert!(files.contains_key(&StorageFile::Wal(1).relative()));
    let manifest = decode_metadata(&files["MANIFEST"], MetadataKind::Manifest).unwrap();
    let MetadataRecord::ManifestV3(manifest) = manifest else {
        panic!("new manifest format");
    };
    assert_eq!(
        manifest
            .previous
            .unwrap()
            .generation
            .checkpoint
            .commit
            .get(),
        0
    );
}

#[test]
fn every_checkpoint_io_error_faults_writer_and_reopen_progresses_around_preserved_orphans() {
    let (baseline, mut store) = prepared();
    let begin = baseline.trace().len();
    completed(store.checkpoint());
    let trace = baseline.trace()[begin..].to_vec();
    for (cut, point) in trace.iter().enumerate() {
        let (disk, mut store) = prepared();
        disk.fail_at(disk.trace().len() + cut);
        assert!(
            matches!(store.checkpoint(), CheckpointOutcome::Unknown(_)),
            "{cut}: {point}"
        );
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted, "{cut}: {point}");
        assert_cut(&store);
        assert!(matches!(
            store.submit(&id(PRODUCER), 2, request()),
            CommitOutcome::Rejected(_)
        ));
        drop(store);
        disk.fail_at(usize::MAX);
        let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        assert_cut(&store);
        let preserved = disk.files();
        completed(store.checkpoint());
        let after = disk.files();
        for (name, bytes) in preserved {
            if name != "MANIFEST" {
                assert_eq!(
                    after.get(&name),
                    Some(&bytes),
                    "changed evidence {name}, cut{cut}: {point}"
                );
            }
        }
        success(store.submit(&id(PRODUCER), 2, request()));
        assert_cut(&store);
    }
}

#[test]
fn checkpoint_hook_unwind_requires_recovery_at_every_publication_boundary() {
    for cut in 0..12 {
        let (disk, mut store) = prepared();
        let mut count = 0;
        store.set_checkpoint_observer(move |_, _| {
            let n = count;
            count += 1;
            if n == cut {
                panic!("owned checkpoint hook");
            }
        });
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| store.checkpoint())).is_err()
        );
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
        assert_cut(&store);
        drop(store);
        disk.crash();
        let mut store = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
        assert_cut(&store);
        completed(store.checkpoint());
        success(store.submit(&id(PRODUCER), 2, request()));
        assert_cut(&store);
    }
}

#[test]
fn corrupt_authoritative_checkpoint_is_preserved_without_using_retained_previous_history() {
    let (disk, mut store) = prepared();
    completed(store.checkpoint());
    drop(store);
    let mut adapter = disk.clone();
    let mut file = adapter
        .open_file(StorageFile::Checkpoint(OLD_COMMIT))
        .unwrap();
    file.seek(SeekFrom::Start(128)).unwrap();
    file.write_all(b"!").unwrap();
    rowvane_core::journal::JournalIo::sync_all(&mut file).unwrap();
    drop(file);
    let before = disk.files();
    let error = match EngineStore::open_with_fs(disk.clone(), StoreOptions::default()) {
        Err(error) => error,
        Ok(_) => panic!("corrupt current checkpoint accepted"),
    };
    assert_eq!(error.code, "CORRUPT_METADATA");
    assert_eq!(disk.files(), before);
}

fn write_model(disk: &ModelFs, role: StorageFile, bytes: &[u8]) {
    use rowvane_core::journal::JournalIo;
    let mut adapter = disk.clone();
    let mut file = adapter.create_file(role).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
    adapter.sync_dir(role.directory()).unwrap();
}
#[test]
fn checkpoint_zero_retry_reports_the_actual_legacy_file_without_io() {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    let before = disk.trace();
    let report = completed(store.checkpoint());
    assert!(report.already_current);
    assert_eq!(disk.trace(), before);
    assert_eq!(
        report.bytes,
        disk.files()[&StorageFile::Checkpoint(0).relative()].len() as u64
    );
}
#[test]
fn bounded_attempt_and_generation_exhaustion_preserve_acknowledged_history() {
    for wal_slots in [false, true] {
        let (disk, mut store) = prepared();
        for slot in 0..1024 {
            let role = if wal_slots {
                StorageFile::Wal(slot + 2)
            } else {
                StorageFile::CheckpointAttempt {
                    cut: OLD_COMMIT,
                    slot,
                }
            };
            write_model(&disk, role, b"partial evidence");
        }
        let before = disk.files();
        assert!(
            matches!(store.checkpoint(), CheckpointOutcome::Unknown(error) if error.code == "CHECKPOINT_RESOURCE_LIMIT")
        );
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
        assert_cut(&store);
        let after = disk.files();
        for (name, bytes) in before {
            assert_eq!(after.get(&name), Some(&bytes));
        }
        drop(store);
        disk.crash();
        let store = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
        assert_cut(&store);
    }
}
#[test]
fn valid_owner_readonly_checkpoint_orphan_is_verified_and_reused_after_recovery() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let temp = Temp::new();
    let mut store =
        EngineStore::initialize(&temp.0, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    store.set_checkpoint_observer(|point, _| {
        if point == CheckpointPoint::CheckpointRenamed {
            panic!("owned rename interruption");
        }
    });
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| store.checkpoint())).is_err());
    drop(store);
    let path = temp.0.join(StorageFile::Checkpoint(OLD_COMMIT).relative());
    let before = fs::read(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    let mut store = EngineStore::open(&temp.0, StoreOptions::default()).unwrap();
    assert_cut(&store);
    let phases = Arc::new(Mutex::new(Vec::new()));
    let seen = phases.clone();
    store.set_checkpoint_observer(move |point, _| seen.lock().unwrap().push(point));
    completed(store.checkpoint());
    assert!(
        !phases
            .lock()
            .unwrap()
            .contains(&CheckpointPoint::CheckpointWritten)
    );
    let candidate = store
        .last_checkpoint_profile()
        .unwrap()
        .phases
        .candidate
        .as_ref()
        .unwrap();
    assert_eq!(candidate.write_nanos, None);
    assert_eq!(fs::read(path).unwrap(), before);
    success(store.submit(&id(PRODUCER), 2, request()));
    assert_cut(&store);
}

#[test]
fn terminal_wal_generation_refuses_rotation_without_wrap_or_losing_the_current_tail() {
    use sha2::{Digest, Sha256};
    let (disk, mut store) = prepared();
    completed(store.checkpoint());
    drop(store);
    let mut manifest = decode_metadata(&disk.files()["MANIFEST"], MetadataKind::Manifest).unwrap();
    let MetadataRecord::ManifestV3(ref mut reference) = manifest else {
        unreachable!()
    };
    let wal = MetadataRecord::WalHeader(WalHeaderMetadata {
        format_version: DecimalU64::new(1),
        semantic_version: DecimalU64::new(1),
        instance_id: id(INSTANCE),
        generation: DecimalU64::new(u64::MAX),
        first_commit: DecimalU64::new(OLD_COMMIT + 1),
    });
    let bytes = encode_metadata(&wal).unwrap();
    write_model(&disk, StorageFile::Wal(u64::MAX), &bytes);
    reference.wal = WalReference {
        file: StorageFile::Wal(u64::MAX).name(),
        generation: DecimalU64::new(u64::MAX),
        first_commit: DecimalU64::new(OLD_COMMIT + 1),
        header_sha256: format!("{:x}", Sha256::digest(&bytes)),
    };
    let temp = StorageFile::ManifestAttempt {
        generation: u64::MAX,
        slot: 0,
    };
    write_model(&disk, temp, &encode_metadata(&manifest).unwrap());
    let mut adapter = disk.clone();
    adapter.rename(temp, StorageFile::Manifest).unwrap();
    adapter.sync_dir(StorageDir::Root).unwrap();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    success(store.submit(&id(PRODUCER), 2, request()));
    assert_cut(&store);
    assert!(
        matches!(store.checkpoint(), CheckpointOutcome::Unknown(error) if error.code == "COUNTER_OVERFLOW")
    );
    assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
    drop(store);
    disk.crash();
    let store = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_cut(&store);
}

#[test]
fn missing_or_corrupt_current_references_never_fall_back_or_modify_native_evidence() {
    use sha2::{Digest, Sha256};
    use std::{collections::BTreeMap, fs, path::Path};
    fn files(root: &Path) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        for dir in ["", "checkpoints", "wal", "diagnostics"] {
            for entry in fs::read_dir(root.join(dir)).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_file() {
                    out.insert(
                        entry
                            .path()
                            .strip_prefix(root)
                            .unwrap()
                            .to_string_lossy()
                            .into_owned(),
                        fs::read(entry.path()).unwrap(),
                    );
                }
            }
        }
        out
    }
    for variant in 0..6 {
        let temp = Temp::new();
        let mut store =
            EngineStore::initialize(&temp.0, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        completed(store.checkpoint());
        drop(store);
        let path = temp.0.join("MANIFEST");
        let mut manifest =
            decode_metadata(&fs::read(&path).unwrap(), MetadataKind::Manifest).unwrap();
        let MetadataRecord::ManifestV3(ref mut reference) = manifest else {
            unreachable!()
        };
        match variant {
            0 => fs::remove_file(temp.0.join(StorageFile::Wal(2).relative())).unwrap(),
            1 => {
                fs::write(&path, b"broken authoritative manifest").unwrap();
            }
            2 => {
                reference.checkpoint.sha256 = "0".repeat(64);
                fs::write(&path, encode_metadata(&manifest).unwrap()).unwrap();
            }
            3 => {
                reference.instance_id = id(TABLE);
                fs::write(&path, encode_metadata(&manifest).unwrap()).unwrap();
            }
            4 => {
                reference.checkpoint.commit = DecimalU64::new(7);
                reference.checkpoint.file = StorageFile::Checkpoint(7).name();
                reference.wal.first_commit = DecimalU64::new(8);
                reference.previous.as_mut().unwrap().wal_seal.end_commit = DecimalU64::new(7);
                fs::write(&path, encode_metadata(&manifest).unwrap()).unwrap();
            }
            _ => {
                let cp = temp.0.join(StorageFile::Checkpoint(OLD_COMMIT).relative());
                let mut bytes = fs::read(&cp).unwrap();
                bytes[16] ^= 1;
                let crc = crc32c::crc32c(&bytes[..60]);
                bytes[60..64].copy_from_slice(&crc.to_le_bytes());
                reference.checkpoint.sha256 = format!("{:x}", Sha256::digest(&bytes));
                fs::write(cp, bytes).unwrap();
                fs::write(&path, encode_metadata(&manifest).unwrap()).unwrap();
            }
        }
        let before = files(&temp.0);
        assert!(
            EngineStore::open(&temp.0, StoreOptions::default()).is_err(),
            "variant {variant}"
        );
        assert_eq!(files(&temp.0), before, "changed evidence variant {variant}");
    }
}
#[test]
fn terminal_tail_and_exhausted_checkpoint_reopen_serve_reads_and_saved_retry_without_wrapping() {
    use rowvane_core::{checkpoint::*, journal::JournalIo, limits::Limits};
    let disk = ModelFs::new();
    drop(OwnedDirectory::initialize_with(disk.clone(), id(INSTANCE)).unwrap());
    let mut snapshot = checkpoint_support::fixture().snapshot_state().unwrap();
    snapshot.commit = DecimalU64::new(u64::MAX - 1);
    snapshot.producers[0].high_water_sequence = DecimalU64::new(u64::MAX - 4);
    snapshot.producers[0]
        .latest_receipt
        .as_mut()
        .unwrap()
        .commit = DecimalU64::new(u64::MAX - 1);
    let mut latest: Request =
        serde_json::from_str(snapshot.producers[0].latest_request_json.as_ref().unwrap()).unwrap();
    latest.expected_commit = None;
    snapshot.producers[0].latest_request_json =
        Some(String::from_utf8(request_bytes(&latest).unwrap()).unwrap());
    snapshot.producers[0].latest_request_sha256 = Some(request_sha256(&latest).unwrap());
    let state = DurableState::from_snapshot(snapshot, Limits::default()).unwrap();
    let mut bytes = Vec::new();
    let summary = write_checkpoint(
        &mut bytes,
        &id(INSTANCE),
        &state,
        CheckpointBudget::default(),
    )
    .unwrap();
    write_model(&disk, StorageFile::Checkpoint(state.commit()), &bytes);
    let wal = MetadataRecord::WalHeader(WalHeaderMetadata {
        format_version: DecimalU64::new(1),
        semantic_version: DecimalU64::new(1),
        instance_id: id(INSTANCE),
        generation: DecimalU64::new(2),
        first_commit: DecimalU64::new(u64::MAX),
    });
    let wal_bytes = encode_metadata(&wal).unwrap();
    write_model(&disk, StorageFile::Wal(2), &wal_bytes);
    use sha2::{Digest, Sha256};
    let manifest = MetadataRecord::ManifestV2(CheckpointManifest {
        format_version: DecimalU64::new(2),
        semantic_version: DecimalU64::new(1),
        instance_id: id(INSTANCE),
        checkpoint: CheckpointReference {
            file: StorageFile::Checkpoint(state.commit()).name(),
            commit: DecimalU64::new(state.commit()),
            sha256: summary.file_sha256,
        },
        wal: WalReference {
            file: StorageFile::Wal(2).name(),
            generation: DecimalU64::new(2),
            first_commit: DecimalU64::new(u64::MAX),
            header_sha256: format!("{:x}", Sha256::digest(&wal_bytes)),
        },
        previous: None,
        exhausted: false,
    });
    let temp = StorageFile::ManifestAttempt {
        generation: 2,
        slot: 0,
    };
    write_model(&disk, temp, &encode_metadata(&manifest).unwrap());
    let mut adapter = disk.clone();
    adapter.rename(temp, StorageFile::Manifest).unwrap();
    adapter.sync_dir(StorageDir::Root).unwrap();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    let body = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![],
    };
    let sequence = u64::MAX - 3;
    assert_eq!(
        success(store.submit(&id(PRODUCER), sequence, body.clone())).commit(),
        u64::MAX
    );
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), u64::MAX);
    assert_eq!(
        success(store.submit(&id(PRODUCER), sequence, body.clone())).commit(),
        u64::MAX
    );
    assert!(
        matches!(store.submit(&id(PRODUCER), sequence + 1, body.clone()), CommitOutcome::Rejected(error) if error.code == "COUNTER_OVERFLOW")
    );
    let report = completed(store.checkpoint());
    assert_eq!(report.cut, u64::MAX);
    assert_eq!(report.generation, 3);
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.recovery_report().replayed_frames, 0);
    assert_eq!(
        store.base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    assert_eq!(
        success(store.submit(&id(PRODUCER), sequence, body)).commit(),
        u64::MAX
    );
    let before = disk.trace();
    assert!(completed(store.checkpoint()).already_current);
    assert_eq!(disk.trace(), before);
    drop(store);
    let mut wal = adapter.open_file(StorageFile::Wal(3)).unwrap();
    wal.seek(SeekFrom::End(0)).unwrap();
    wal.write_all(b"x").unwrap();
    wal.sync_all().unwrap();
    drop(wal);
    let before = disk.files();
    assert!(
        matches!(EngineStore::open_with_fs(disk.clone(), StoreOptions::default()), Err(error) if error.code == "CORRUPT_JOURNAL")
    );
    assert_eq!(disk.files(), before);
}
