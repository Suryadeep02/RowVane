mod storage_support;
use rowvane_core::{
    DataType, Identifier, Value, database::Mutation, durable::*, journal::JournalIo,
    limits::Limits, storage::*,
};
use std::{
    io::{Read, Seek, SeekFrom, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};
use storage_support::ModelFs;
const TABLE: &str = "11111111-1111-4111-8111-111111111111";
const PRODUCER: &str = "22222222-2222-4222-8222-222222222222";
const VIEW: &str = "33333333-3333-4333-8333-333333333333";
fn id(value: &str) -> Id {
    Id::new(value).unwrap()
}
fn name(value: &str) -> Identifier {
    Identifier::new(value, false).unwrap()
}
fn definition() -> TableDefinition {
    TableDefinition {
        name: name("facts"),
        primary_key_column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
        columns: vec![
            StoredColumn {
                column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
                name: name("id"),
                data_type: DataType::Int64,
                nullable: false,
            },
            StoredColumn {
                column_id: id("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
                name: name("amount"),
                data_type: DataType::Int64,
                nullable: true,
            },
        ],
    }
}
fn request(amount: i64) -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(3)),
        operations: vec![Mutation::Upsert {
            table_id: TABLE.into(),
            row: vec![Value::Int64(Some(1)), Value::Int64(Some(amount))],
        }],
    }
}
fn submission(producer: Id, request: Request) -> GroupSubmission {
    GroupSubmission {
        origin: GroupOrigin::Producer(producer),
        sequence: 1,
        request,
    }
}
fn submit_group(
    store: &mut EngineStore<ModelFs>,
    requests: Vec<GroupSubmission>,
    published: impl FnMut(&EngineStore<ModelFs>, usize, &DurableReceipt, Option<CommitSummary>),
) -> Vec<CommitOutcome> {
    store.submit_group(
        requests.len(),
        |_, index| Ok(requests[index].clone()),
        published,
    )
}
fn success(outcome: CommitOutcome) -> DurableReceipt {
    match outcome {
        CommitOutcome::Committed(receipt) => receipt,
        _ => panic!("expected committed outcome: {outcome:?}"),
    }
}
fn rejection(outcome: CommitOutcome) -> String {
    match outcome {
        CommitOutcome::Rejected(error) => error.code,
        _ => panic!("expected rejected outcome: {outcome:?}"),
    }
}
fn checkpoint(store: &mut EngineStore<ModelFs>) -> CheckpointReport {
    match store.checkpoint() {
        CheckpointOutcome::Completed(report) => report,
        other => panic!("checkpoint did not complete: {other:?}"),
    }
}
fn ready(disk: ModelFs) -> EngineStore<ModelFs> {
    let mut store = EngineStore::initialize_with_fs(
        disk,
        id("44444444-4444-4444-8444-444444444444"),
        StoreOptions::default(),
    )
    .unwrap();
    assert_eq!(
        success(store.create_table(id(TABLE), definition())).commit(),
        1
    );
    assert_eq!(
        success(store.register_view(
            id(VIEW),
            name("totals"),
            "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts".into()
        ))
        .commit(),
        2
    );
    assert_eq!(
        success(store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "writer".into()
            }
        ))
        .commit(),
        3
    );
    store
}

#[test]
fn adopting_and_reusing_a_producer_slot_preserves_receipts_and_fences_old_writes() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let producer = id(PRODUCER);
    let initial = success(store.submit(&producer, 1, request(10)));
    let old = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    let adopt = ProducerSlotRequest {
        key: old,
        operation_id: id("11111111-1111-4111-8111-111111111115"),
        expected_commit: DecimalU64::new(4),
        action: ProducerSlotAction::Adopt {
            producer_id: producer.clone(),
        },
    };
    let adopted = success(store.apply_producer_slot(adopt.clone()));
    assert_eq!(adopted.commit(), 5);
    assert_eq!(success(store.apply_producer_slot(adopt)), adopted);
    assert_eq!(success(store.submit_in_slot(old, 1, request(10))), initial);
    assert_eq!(
        rejection(store.submit(&producer, 1, request(10))),
        "PRODUCER_GENERATION_REQUIRED"
    );

    let mut retire = ProducerSlotRequest {
        key: old,
        operation_id: id("11111111-1111-4111-8111-111111111116"),
        expected_commit: DecimalU64::new(5),
        action: ProducerSlotAction::Retire {
            last_sequence: DecimalU64::new(0),
            last_request_sha256: None,
        },
    };
    let before = disk.trace();
    assert_eq!(
        rejection(store.apply_producer_slot(retire.clone())),
        "PRODUCER_RECEIPT_CHANGED"
    );
    assert_eq!(disk.trace(), before);
    retire.action = ProducerSlotAction::Retire {
        last_sequence: DecimalU64::new(1),
        last_request_sha256: Some(request_sha256(&request(10)).unwrap()),
    };
    let retired = success(store.apply_producer_slot(retire.clone()));
    assert_eq!(retired.commit(), 6);
    assert_eq!(success(store.apply_producer_slot(retire.clone())), retired);
    assert_eq!(
        rejection(store.submit_in_slot(old, 2, request(11))),
        "PRODUCER_SLOT_VACANT"
    );
    let without_active_producer = store.base_snapshot().unwrap();
    assert_eq!(checkpoint(&mut store).cut, 6);
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.recovery_report().replayed_frames, 0);
    assert_eq!(store.base_snapshot().unwrap(), without_active_producer);
    assert_eq!(success(store.apply_producer_slot(retire.clone())), retired);

    let current = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(2),
    };
    let activate = ProducerSlotRequest {
        key: current,
        operation_id: id("11111111-1111-4111-8111-111111111117"),
        expected_commit: DecimalU64::new(6),
        action: ProducerSlotAction::Activate {
            producer_id: producer.clone(),
            definition: RegistrationDefinition {
                label: "new writer".into(),
            },
        },
    };
    assert_eq!(success(store.apply_producer_slot(activate)).commit(), 7);
    drop(store);
    let mut reopened = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    let before = disk.trace();
    assert_eq!(
        rejection(reopened.apply_producer_slot(retire)),
        "PRODUCER_GENERATION_STALE"
    );
    assert_eq!(
        rejection(reopened.submit_in_slot(old, 1, request(10))),
        "PRODUCER_GENERATION_STALE"
    );
    assert_eq!(
        rejection(reopened.register_producer(
            producer,
            RegistrationDefinition {
                label: "new writer".into()
            }
        )),
        "PRODUCER_GENERATION_REQUIRED"
    );
    assert_eq!(disk.trace(), before);
    let mut fresh = request(20);
    fresh.expected_commit = Some(DecimalU64::new(7));
    let written = success(reopened.submit_in_slot(current, 1, fresh.clone()));
    assert_eq!(written.commit(), 8);
    drop(reopened);
    disk.crash();
    let mut reopened = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(reopened.recovery_report().replayed_frames, 2);
    assert_eq!(
        success(reopened.submit_in_slot(current, 1, fresh.clone())),
        written
    );
    assert_eq!(checkpoint(&mut reopened).cut, 8);
    drop(reopened);
    disk.crash();
    let mut reopened = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(reopened.recovery_report().replayed_frames, 0);
    assert_eq!(
        success(reopened.submit_in_slot(current, 1, fresh.clone())),
        written
    );
    assert_eq!(
        rejection(reopened.submit_in_slot(old, 1, fresh)),
        "PRODUCER_GENERATION_STALE"
    );
}

#[test]
fn adoption_blocks_only_the_gateway_managed_identity() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let ordinary = id("11111111-1111-4111-8111-111111111119");
    let gateway = id("11111111-1111-4111-8111-111111111120");
    let registration = |suffix: &str| RegistrationDefinition {
        label: format!("{DELIVERY_PRODUCER_LABEL_PREFIX}{suffix}"),
    };
    success(store.register_producer(ordinary.clone(), registration("billing import")));
    success(store.register_producer(gateway.clone(), registration(gateway.as_str())));
    let mut adopt = ProducerSlotRequest {
        key: ProducerSlotKey {
            slot: 1,
            generation: DecimalU64::new(1),
        },
        operation_id: id("11111111-1111-4111-8111-111111111115"),
        expected_commit: DecimalU64::new(5),
        action: ProducerSlotAction::Adopt {
            producer_id: gateway,
        },
    };
    let before = disk.trace();
    assert_eq!(
        rejection(store.apply_producer_slot(adopt.clone())),
        "PRODUCER_RESERVED"
    );
    assert_eq!(disk.trace(), before);
    adopt.action = ProducerSlotAction::Adopt {
        producer_id: ordinary,
    };
    let receipt = success(store.apply_producer_slot(adopt.clone()));
    assert_eq!(checkpoint(&mut store).cut, receipt.commit());
    drop(store);
    disk.crash();
    let mut reopened = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(success(reopened.apply_producer_slot(adopt)), receipt);
}

#[test]
fn full_legacy_inventory_reclaims_capacity_only_in_its_retired_slot() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let producer = id(PRODUCER);
    let definition = RegistrationDefinition {
        label: "direct writer".into(),
    };
    for number in 1..MAX_PRODUCERS {
        let id = id(&format!("11111111-1111-4111-8111-{number:012x}"));
        success(store.register_producer(id, definition.clone()));
    }
    assert_eq!(store.producer_count(), MAX_PRODUCERS);
    assert_eq!(
        store
            .producer_inventory()
            .filter(|entry| entry.active && entry.key.is_none())
            .count(),
        MAX_PRODUCERS
    );
    let key = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    let before = disk.trace();
    let mut open = ProducerSlotRequest {
        key,
        operation_id: id("11111111-1111-4111-8111-111111111115"),
        expected_commit: DecimalU64::new(store.published_commit()),
        action: ProducerSlotAction::Activate {
            producer_id: id("11111111-1111-4111-8111-111111111121"),
            definition: definition.clone(),
        },
    };
    assert_eq!(
        rejection(store.apply_producer_slot(open.clone())),
        "PRODUCER_LIMIT"
    );
    assert_eq!(disk.trace(), before);
    open.action = ProducerSlotAction::Adopt {
        producer_id: producer.clone(),
    };
    success(store.apply_producer_slot(open));
    success(store.apply_producer_slot(ProducerSlotRequest {
        key,
        operation_id: id("11111111-1111-4111-8111-111111111116"),
        expected_commit: DecimalU64::new(store.published_commit()),
        action: ProducerSlotAction::Retire {
            last_sequence: DecimalU64::new(0),
            last_request_sha256: None,
        },
    }));
    assert_eq!(store.producer_count(), MAX_PRODUCERS - 1);
    let vacant = store
        .producer_inventory()
        .find(|entry| entry.key == Some(key))
        .unwrap();
    assert_eq!(vacant.producer_id, &producer);
    assert!(!vacant.active);
    assert_eq!(vacant.high_water_sequence, None);
    assert_eq!(
        rejection(store.register_producer(
            id("11111111-1111-4111-8111-111111111125"),
            definition.clone()
        )),
        "PRODUCER_LIMIT"
    );
    let reused = success(store.apply_producer_slot(ProducerSlotRequest {
        key: ProducerSlotKey {
            generation: DecimalU64::new(2),
            ..key
        },
        operation_id: id("11111111-1111-4111-8111-111111111117"),
        expected_commit: DecimalU64::new(store.published_commit()),
        action: ProducerSlotAction::Activate {
            producer_id: producer,
            definition,
        },
    }));
    assert_eq!(store.producer_count(), MAX_PRODUCERS);
    assert_eq!(checkpoint(&mut store).cut, reused.commit());
}

#[test]
fn producer_retirement_replays_only_if_its_wal_sync_survived() {
    let key = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    let retire = ProducerSlotRequest {
        key,
        operation_id: id("11111111-1111-4111-8111-111111111116"),
        expected_commit: DecimalU64::new(4),
        action: ProducerSlotAction::Retire {
            last_sequence: DecimalU64::new(0),
            last_request_sha256: None,
        },
    };
    let setup = |disk: &ModelFs| {
        let mut store = ready(disk.clone());
        success(store.apply_producer_slot(ProducerSlotRequest {
            key,
            operation_id: id("11111111-1111-4111-8111-111111111115"),
            expected_commit: DecimalU64::new(3),
            action: ProducerSlotAction::Adopt {
                producer_id: id(PRODUCER),
            },
        }));
        store
    };
    let reference = ModelFs::new();
    let mut baseline = setup(&reference);
    let start = reference.trace().len();
    let receipt = success(baseline.apply_producer_slot(retire.clone()));
    let phases = reference.trace()[start..].to_vec();
    for (when, published) in [("before", 4), ("after", 5)] {
        let operation = format!("{when}:sync:wal/wal-00000000000000000001.log");
        let cut = phases.iter().position(|phase| phase == &operation).unwrap();
        let disk = ModelFs::new();
        let mut store = setup(&disk);
        disk.fail_at(disk.trace().len() + cut);
        assert!(matches!(
            store.apply_producer_slot(retire.clone()),
            CommitOutcome::Unknown(_)
        ));
        assert_eq!(store.published_commit(), 4);
        drop(store);
        disk.crash();
        let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
        assert_eq!(recovered.published_commit(), published);
        assert_eq!(
            success(recovered.apply_producer_slot(retire.clone())),
            receipt
        );
        assert_eq!(
            rejection(recovered.submit_in_slot(key, 1, request(10))),
            "PRODUCER_SLOT_VACANT"
        );
    }
}

#[test]
fn producer_slot_checkpoint_refuses_when_the_same_staging_budget_cannot_rebuild_it() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let key = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    let adopted = success(store.apply_producer_slot(ProducerSlotRequest {
        key,
        operation_id: id("11111111-1111-4111-8111-111111111115"),
        expected_commit: DecimalU64::new(3),
        action: ProducerSlotAction::Adopt {
            producer_id: id(PRODUCER),
        },
    }));
    drop(store);
    disk.crash();
    let mut options = StoreOptions::default();
    options.limits.max_staged_bytes = 40_000;
    let mut store = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    let before = disk.files();
    let result = store.checkpoint();
    assert!(
        matches!(&result, CheckpointOutcome::Rejected(error) if error.code == "CHECKPOINT_RECOVERY_LIMIT"),
        "{result:?}"
    );
    assert_eq!(store.lifecycle(), StoreLifecycle::Ready);
    assert_eq!(disk.files(), before);
    drop(store);
    disk.crash();
    let store = EngineStore::open_with_fs(disk.clone(), options).unwrap();
    assert_eq!(store.published_commit(), adopted.commit());
    assert_eq!(store.producer_slots().next().unwrap().receipt.key, key);
    drop(store);
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(checkpoint(&mut store).cut, adopted.commit());
    drop(store);
    disk.crash();
    let reopened = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(reopened.recovery_report().replayed_frames, 0);
    assert_eq!(reopened.producer_slots().next().unwrap().receipt.key, key);
}

#[test]
fn checkpoint_publication_interruptions_preserve_a_vacant_producer_fence() {
    use CheckpointPoint::*;
    for (stop, checkpoint_cut) in [
        (CheckpointVerified, 0),
        (ManifestReplaced, 0),
        (RootSynchronized, 5),
    ] {
        let disk = ModelFs::new();
        let mut store = ready(disk.clone());
        let key = ProducerSlotKey {
            slot: 1,
            generation: DecimalU64::new(1),
        };
        success(store.apply_producer_slot(ProducerSlotRequest {
            key,
            operation_id: id("11111111-1111-4111-8111-111111111115"),
            expected_commit: DecimalU64::new(3),
            action: ProducerSlotAction::Adopt {
                producer_id: id(PRODUCER),
            },
        }));
        let retire = ProducerSlotRequest {
            key,
            operation_id: id("11111111-1111-4111-8111-111111111116"),
            expected_commit: DecimalU64::new(4),
            action: ProducerSlotAction::Retire {
                last_sequence: DecimalU64::new(0),
                last_request_sha256: None,
            },
        };
        let receipt = success(store.apply_producer_slot(retire.clone()));
        store.set_checkpoint_observer(move |point, _| {
            assert_ne!(
                point, stop,
                "owned interruption during checkpoint publication"
            );
        });
        assert!(catch_unwind(AssertUnwindSafe(|| store.checkpoint())).is_err());
        drop(store);
        disk.crash();
        let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
        assert_eq!(
            recovered.checkpoint_generation().checkpoint.commit.get(),
            checkpoint_cut
        );
        assert_eq!(success(recovered.apply_producer_slot(retire)), receipt);
        assert_eq!(
            rejection(recovered.submit_in_slot(key, 1, request(10))),
            "PRODUCER_SLOT_VACANT"
        );
    }
}

#[test]
fn validation_and_exact_retries_do_no_io_and_publication_follows_complete_sync() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let before = disk.trace();
    let mut bad = request(10);
    bad.operations.push(Mutation::Insert {
        table_id: TABLE.into(),
        row: vec![Value::Int64(Some(2)), Value::Text(Some("invalid".into()))],
    });
    assert_eq!(
        rejection(store.submit(&id(PRODUCER), 1, bad)),
        "TYPE_MISMATCH"
    );
    assert_eq!(disk.trace(), before);
    assert_eq!(store.published_commit(), 3);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let capture = observed.clone();
    store.set_observer(move |point: CommitPoint, state: &DurableState| {
        capture.lock().unwrap().push((
            point,
            state.commit(),
            state.database().table_rows(TABLE).unwrap().len(),
        ))
    });
    let receipt = success(store.submit(&id(PRODUCER), 1, request(10)));
    assert_eq!(receipt.commit(), 4);
    assert_eq!(
        *observed.lock().unwrap(),
        vec![
            (CommitPoint::Prepared, 3, 0),
            (CommitPoint::BeforeAppend, 3, 0),
            (CommitPoint::Written, 3, 0),
            (CommitPoint::Synchronized, 3, 0),
            (CommitPoint::Published, 4, 1)
        ]
    );
    let trace = disk.trace();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request(10))),
        receipt
    );
    assert_eq!(disk.trace(), trace);
    assert_eq!(store.snapshot(VIEW).unwrap().commit, 4);
}

#[test]
fn commit_summary_tracks_only_new_published_work_without_affecting_replay() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    assert!(store.take_commit_summary().is_none());
    store.set_commit_summaries(true);
    let receipt = success(store.submit(&id(PRODUCER), 1, request(10)));
    let summary = store.take_commit_summary().unwrap();
    assert_eq!(summary.commit, 4);
    assert_eq!(summary.operation_count, Some(1));
    assert_eq!(summary.changed_key_count, Some(1));
    assert!(summary.work_units > 0);
    assert!(summary.staged_bytes_estimate > 0);
    assert!(summary.synchronized_elapsed_us <= summary.published_elapsed_us);
    assert!(store.take_commit_summary().is_none());
    let trace = disk.trace();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request(10))),
        receipt
    );
    assert!(store.take_commit_summary().is_none());
    assert_eq!(
        rejection(store.submit(&id(PRODUCER), 1, request(20))),
        "IDEMPOTENCY_CONFLICT"
    );
    assert!(store.take_commit_summary().is_none());
    assert_eq!(trace, disk.trace());
    assert_eq!(store.published_commit(), 4);

    let control_disk = ModelFs::new();
    let mut control = ready(control_disk.clone());
    assert_eq!(
        success(control.submit(&id(PRODUCER), 1, request(10))),
        receipt
    );
    let journal = |mut fs: ModelFs| {
        let mut bytes = Vec::new();
        fs.open_file(StorageFile::Wal(1))
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        bytes
    };
    assert_eq!(journal(disk.clone()), journal(control_disk));
    drop(store);
    disk.crash();
    let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(recovered.published_commit(), 4);
    assert!(recovered.take_commit_summary().is_none());
    assert_eq!(
        success(recovered.submit(&id(PRODUCER), 1, request(10))),
        receipt
    );
}

#[test]
fn lost_response_reopens_and_returns_the_original_receipt_without_a_second_commit() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let receipt = success(store.submit(&id(PRODUCER), 1, request(10)));
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 4);
    assert_eq!(store.recovery_report().replayed_frames, 4);
    let trace = disk.trace();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request(10))),
        receipt
    );
    assert_eq!(store.published_commit(), 4);
    assert_eq!(disk.trace(), trace);
    assert_eq!(
        store
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        1
    );
}

#[test]
fn impossible_zero_payload_crc_in_partial_header_refuses_open_without_truncation() {
    use rowvane_core::journal::{Frame, RecordKind, encode_frame};
    let disk = ModelFs::new();
    drop(ready(disk.clone()));
    let mut bytes = encode_frame(
        &Frame {
            kind: RecordKind::DataBatch,
            instance: [
                0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x84, 0x44, 0x44, 0x44, 0x44, 0x44,
                0x44, 0x44,
            ],
            generation: 1,
            commit: 4,
            previous_commit: 3,
            payload: Vec::new(),
        },
        0,
    )
    .unwrap();
    bytes[64] = 1;
    let mut wal = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
    wal.seek(SeekFrom::End(0)).unwrap();
    wal.write_all(&bytes[..65]).unwrap();
    wal.sync_all().unwrap();
    drop(wal);
    let before = disk.files();
    assert_eq!(
        match EngineStore::open_with_fs(disk.clone(), StoreOptions::default()) {
            Err(e) => e.code,
            Ok(_) => panic!("provably invalid header was repaired"),
        },
        "CORRUPT_JOURNAL"
    );
    assert_eq!(disk.files(), before);
}

#[test]
fn zero_length_typed_payload_is_impossible_even_before_the_header_finishes() {
    use rowvane_core::journal::{Frame, RecordKind, encode_frame};
    for cut in [24, 65, 71, 72] {
        let disk = ModelFs::new();
        drop(ready(disk.clone()));
        let bytes = encode_frame(
            &Frame {
                kind: RecordKind::DataBatch,
                instance: [
                    0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x84, 0x44, 0x44, 0x44, 0x44,
                    0x44, 0x44, 0x44,
                ],
                generation: 1,
                commit: 4,
                previous_commit: 3,
                payload: Vec::new(),
            },
            0,
        )
        .unwrap();
        let mut wal = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
        wal.seek(SeekFrom::End(0)).unwrap();
        wal.write_all(&bytes[..cut]).unwrap();
        wal.sync_all().unwrap();
        drop(wal);
        let before = disk.files();
        assert!(
            EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).is_err(),
            "impossible typed header repaired at {cut}"
        );
        assert_eq!(disk.files(), before);
    }
}

#[test]
fn complete_invalid_payload_with_incomplete_footer_is_refused_and_preserved() {
    use rowvane_core::journal::{Frame, RecordKind, encode_frame};
    for (payload, code) in [
        (
            include_bytes!("fixtures/durable/data-v1.json").as_slice(),
            "REPLAY_MISMATCH",
        ),
        (b"{}".as_slice(), "INVALID_DURABLE_PAYLOAD"),
    ] {
        let disk = ModelFs::new();
        drop(ready(disk.clone()));
        let frame = Frame {
            kind: RecordKind::DataBatch,
            instance: [
                0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x84, 0x44, 0x44, 0x44, 0x44, 0x44,
                0x44, 0x44,
            ],
            generation: 1,
            commit: 4,
            previous_commit: 3,
            payload: payload.to_vec(),
        };
        let bytes = encode_frame(&frame, 1_048_576).unwrap();
        let mut wal = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
        wal.seek(SeekFrom::End(0)).unwrap();
        wal.write_all(&bytes[..bytes.len() - 8]).unwrap();
        wal.sync_all().unwrap();
        drop(wal);
        let before = disk.files();
        assert_eq!(
            match EngineStore::open_with_fs(disk.clone(), StoreOptions::default()) {
                Err(e) => e.code,
                Ok(_) => panic!("invalid complete typed payload was repaired"),
            },
            code
        );
        assert_eq!(disk.files(), before);
    }
}

#[test]
fn sync_failure_faults_the_writer_and_retained_complete_records_resolve_on_recovery() {
    let reference = ModelFs::new();
    let mut baseline = ready(reference.clone());
    let start = reference.trace().len();
    success(baseline.submit(&id(PRODUCER), 1, request(10)));
    let phases = reference.trace()[start..].to_vec();
    drop(baseline);
    for wanted in [
        "before:sync:wal/wal-00000000000000000001.log",
        "after:sync:wal/wal-00000000000000000001.log",
    ] {
        let offset = phases.iter().position(|s| s == wanted).unwrap();
        let disk = ModelFs::new();
        let mut store = ready(disk.clone());
        disk.fail_at(disk.trace().len() + offset);
        assert!(matches!(
            store.submit(&id(PRODUCER), 1, request(10)),
            CommitOutcome::Unknown(_)
        ));
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
        assert_eq!(store.published_commit(), 3);
        assert_eq!(
            rejection(store.submit(&id(PRODUCER), 1, request(10))),
            "WRITER_FAULTED"
        );
        drop(store);
        disk.crash();
        let mut recovered =
            EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        let expected = if wanted.starts_with("after") { 4 } else { 3 };
        assert_eq!(recovered.published_commit(), expected);
        assert_eq!(
            success(recovered.submit(&id(PRODUCER), 1, request(10))).commit(),
            4
        );
        assert_eq!(recovered.published_commit(), 4);
    }
}

#[test]
fn panic_after_sync_fault_stops_before_publication_and_recovery_restores_committed_state() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    store.set_observer(|point: CommitPoint, _: &DurableState| {
        if point == CommitPoint::Synchronized {
            panic!("owned synthetic crash after sync");
        }
    });
    assert!(
        catch_unwind(AssertUnwindSafe(|| store.submit(
            &id(PRODUCER),
            1,
            request(10)
        )))
        .is_err()
    );
    assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
    assert_eq!(store.published_commit(), 3);
    assert_eq!(
        rejection(store.submit(&id(PRODUCER), 1, request(10))),
        "WRITER_FAULTED"
    );
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 4);
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request(10))).commit(),
        4
    );
}

#[test]
fn surviving_complete_unacknowledged_record_is_replayed_and_synchronized() {
    let disk = ModelFs::new();
    let store = ready(disk.clone());
    let mut fresh = DurableState::new(Limits::default());
    // Obtain a real prepared transition using a private equivalent state,
    // then place its complete frame in the visible but unsynchronized WAL.
    let mut file = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
    file.seek(SeekFrom::Start(202)).unwrap();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    rowvane_core::journal::scan_journal(
        &mut std::io::Cursor::new(bytes),
        rowvane_core::journal::FrameContext {
            instance: [
                0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x84, 0x44, 0x44, 0x44, 0x44, 0x44,
                0x44, 0x44,
            ],
            generation: 1,
            next_commit: 1,
        },
        |frame| fresh.apply_replay(&decode_transition(frame)?, frame.commit),
    )
    .unwrap();
    let DurablePreparation::Pending(candidate) =
        fresh.prepare_submit(&id(PRODUCER), 1, request(10)).unwrap()
    else {
        panic!("pending")
    };
    let frame = rowvane_core::journal::Frame {
        kind: candidate.transition().kind(),
        instance: [
            0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x44, 0x84, 0x44, 0x44, 0x44, 0x44, 0x44,
            0x44, 0x44,
        ],
        generation: 1,
        commit: 4,
        previous_commit: 3,
        payload: encode_transition(candidate.transition()).unwrap(),
    };
    let encoded = rowvane_core::journal::encode_frame(&frame, 8 * 1_048_576).unwrap();
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(&encoded).unwrap();
    drop(file);
    drop(store);
    let store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 4);
    drop(store);
    disk.crash();
    assert_eq!(
        EngineStore::open_with_fs(disk, StoreOptions::default())
            .unwrap()
            .published_commit(),
        4
    );
}

#[test]
fn incomplete_tail_is_quarantined_before_truncation_and_corrupt_complete_tail_is_preserved() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    success(store.submit(&id(PRODUCER), 1, request(10)));
    drop(store);
    let old = disk.files()["wal/wal-00000000000000000001.log"].clone();
    let mut file = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(b"IVMLOG01").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 4);
    assert_eq!(store.recovery_report().repaired_tail_bytes, 8);
    assert_eq!(disk.files()["wal/wal-00000000000000000001.log"], old);
    assert!(
        disk.files()
            .iter()
            .any(|(path, data)| path.starts_with("diagnostics/") && data == b"IVMLOG01")
    );
    drop(store);
    let mut file = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
    file.seek(SeekFrom::End(-1)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let before = disk.files();
    assert_eq!(
        match EngineStore::open_with_fs(disk.clone(), StoreOptions::default()) {
            Err(e) => e.code,
            Ok(_) => panic!("corrupt complete tail accepted"),
        },
        "CORRUPT_JOURNAL"
    );
    assert_eq!(disk.files(), before);
}

#[test]
fn restart_preserves_history_under_tighter_new_write_limits_and_retry_is_still_exact() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    success(store.submit(&id(PRODUCER), 1, request(10)));
    drop(store);
    disk.crash();
    let options = StoreOptions {
        limits: Limits {
            max_batch_ops: 0,
            max_rows_per_table: 0,
            max_total_rows: 0,
            max_tables: 0,
            max_views: 0,
            max_work: 0,
            max_groups: 0,
            max_join_bucket: 0,
            max_delta_rows: 0,
            ..Limits::default()
        },
        max_payload_bytes: 1,
        max_wal_bytes: 1,
        ..StoreOptions::default()
    };
    let mut store = EngineStore::open_with_fs(disk.clone(), options).unwrap();
    assert_eq!(store.published_commit(), 4);
    let trace = disk.trace();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request(10))).commit(),
        4
    );
    assert_eq!(disk.trace(), trace);
    let mut next = request(20);
    next.expected_commit = None;
    assert!(matches!(
        store.submit(&id(PRODUCER), 2, next),
        CommitOutcome::Rejected(_)
    ));
    assert_eq!(store.published_commit(), 4);
}

#[test]
fn wal_ceiling_and_advisory_free_space_refuse_before_append_and_allow_later_progress() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let before = disk.files();
    disk.free_space(1);
    assert_eq!(
        rejection(store.submit(&id(PRODUCER), 1, request(10))),
        "DISK_BUDGET_EXCEEDED"
    );
    assert_eq!(disk.files(), before);
    assert_eq!(store.lifecycle(), StoreLifecycle::Ready);
    assert_eq!(store.published_commit(), 3);
    disk.free_space(u64::MAX);
    assert_eq!(
        success(store.submit(&id(PRODUCER), 1, request(10))).commit(),
        4
    );
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(
        disk.clone(),
        StoreOptions {
            // A7 can rotate a full WAL. This ceiling cannot fit even an empty
            // generation plus the frame and must still refuse without I/O.
            max_wal_bytes: 1,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    let mut next = request(20);
    next.expected_commit = None;
    let before = disk.files();
    assert_eq!(
        rejection(store.submit(&id(PRODUCER), 2, next)),
        "DISK_BUDGET_EXCEEDED"
    );
    assert_eq!(disk.files(), before);
    assert_eq!(store.published_commit(), 4);
}

#[test]
fn inadequate_recovery_memory_preserves_history_and_later_adequate_open_progresses() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    success(store.submit(&id(PRODUCER), 1, request(10)));
    drop(store);
    disk.crash();
    let before = disk.files();
    let options = StoreOptions {
        limits: Limits {
            max_state_bytes: 1,
            ..Limits::default()
        },
        ..StoreOptions::default()
    };
    assert_eq!(
        match EngineStore::open_with_fs(disk.clone(), options) {
            Err(error) => error.code,
            Ok(_) => panic!("inadequate resources accepted"),
        },
        "RECOVERY_RESOURCE_INCOMPATIBLE"
    );
    assert_eq!(disk.files(), before);
    let mut store = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 4);
    let mut next = request(20);
    next.expected_commit = None;
    assert_eq!(success(store.submit(&id(PRODUCER), 2, next)).commit(), 5);
}

#[test]
fn native_restart_and_simultaneous_same_producer_requests_have_one_accepted_order() {
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/coordinator-tests");
    fs::create_dir_all(&parent).unwrap();
    let temp = loop {
        let path = parent.join(format!(
            "{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        match fs::create_dir(&path) {
            Ok(()) => break Temp(path),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => panic!("temporary directory: {e}"),
        }
    };
    let root = temp.0.join("db");
    let mut store = EngineStore::initialize(
        &root,
        id("44444444-4444-4444-8444-444444444444"),
        StoreOptions::default(),
    )
    .unwrap();
    success(store.create_table(id(TABLE), definition()));
    success(store.register_view(
        id(VIEW),
        name("totals"),
        "SELECT COUNT(*) AS n FROM facts".into(),
    ));
    success(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "writer".into(),
        },
    ));
    let shared = Arc::new(Mutex::new(store));
    let workers = [10, 20].map(|value| {
        let shared = shared.clone();
        std::thread::spawn(move || {
            shared
                .lock()
                .unwrap()
                .submit(&id(PRODUCER), 1, request(value))
        })
    });
    let outcomes = workers.map(|worker| worker.join().unwrap());
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CommitOutcome::Committed(_)))
            .count(),
        1
    );
    assert_eq!(outcomes.iter().filter(|outcome|matches!(outcome,CommitOutcome::Rejected(e) if e.code=="IDEMPOTENCY_CONFLICT")).count(),1);
    drop(shared);
    let store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 4);
    assert_eq!(
        store
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        1
    );
    assert_eq!(store.snapshot(VIEW).unwrap().result.rows().len(), 1);
}

#[test]
fn grouped_requests_keep_validation_independent_and_publish_after_shared_sync() {
    use rowvane_core::journal::{FrameContext, scan_journal};

    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let invalid_writer = id("22222222-2222-4222-8222-222222222223");
    let last_writer = id("22222222-2222-4222-8222-222222222224");
    for writer in [&invalid_writer, &last_writer] {
        success(store.register_producer(
            writer.clone(),
            RegistrationDefinition {
                label: "group-writer".into(),
            },
        ));
    }
    assert!(store.data_sync_widths().iter().all(|count| *count == 0));
    let observations = Arc::new(Mutex::new(Vec::new()));
    let capture = observations.clone();
    store.set_observer(move |point, state| capture.lock().unwrap().push((point, state.commit())));
    let mut first = request(10);
    first.expected_commit = Some(DecimalU64::new(5));
    let mut invalid = request(999);
    invalid.expected_commit = Some(DecimalU64::new(6));
    invalid.operations.push(Mutation::Insert {
        table_id: TABLE.into(),
        row: vec![Value::Int64(Some(2)), Value::Text(Some("invalid".into()))],
    });
    let mut last = request(20);
    last.expected_commit = Some(DecimalU64::new(6));

    let original_wal = disk.files()["wal/wal-00000000000000000001.log"].len();
    let before = disk.trace().len();
    let mut reported_prefixes = Vec::new();
    let mut outcomes = submit_group(
        &mut store,
        vec![
            submission(id(PRODUCER), first.clone()),
            submission(invalid_writer, invalid),
            submission(last_writer.clone(), last.clone()),
            submission(id(PRODUCER), first.clone()),
        ],
        |store, index, receipt, _| {
            assert_eq!(store.published_commit(), receipt.commit());
            assert_eq!(store.data_sync_widths()[1], 1);
            assert_eq!(index, if receipt.commit() == 6 { 0 } else { 2 });
            reported_prefixes.push((receipt.commit(), store.published_active_wal_bytes()));
        },
    )
    .into_iter();
    let first_receipt = success(outcomes.next().unwrap());
    assert_eq!(first_receipt.commit(), 6);
    assert_eq!(rejection(outcomes.next().unwrap()), "TYPE_MISMATCH");
    let last_receipt = success(outcomes.next().unwrap());
    assert_eq!(last_receipt.commit(), 7);
    assert_eq!(success(outcomes.next().unwrap()), first_receipt);
    assert!(outcomes.next().is_none());
    assert_eq!(&store.data_sync_widths()[..3], &[0, 1, 0]);
    let contents = &disk.files()["wal/wal-00000000000000000001.log"];
    assert_eq!(reported_prefixes.len(), 2);
    assert!(reported_prefixes[0].1 < reported_prefixes[1].1);
    assert_eq!(reported_prefixes[1].1, contents.len() as u64);
    let mut instance = [0x44; 16];
    instance[8] = 0x84;
    for (commit, end) in reported_prefixes {
        let mut prefix = &contents[original_wal..usize::try_from(end).unwrap()];
        let scanned = scan_journal(
            &mut prefix,
            FrameContext {
                instance,
                generation: 1,
                next_commit: 6,
            },
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(scanned.last_commit, commit);
        assert_eq!(scanned.valid_bytes, end - original_wal as u64);
        assert!(scanned.incomplete_tail.is_empty());
    }
    let trace = disk.trace();
    assert_eq!(
        trace[before..]
            .iter()
            .filter(|op| op.starts_with("before:sync:wal/"))
            .count(),
        1
    );

    let events = observations.lock().unwrap();
    let sync = events
        .iter()
        .position(|(point, _)| *point == CommitPoint::Synchronized)
        .unwrap();
    let published: Vec<_> = events
        .iter()
        .enumerate()
        .filter_map(|(index, (point, cut))| {
            (*point == CommitPoint::Published).then_some((index, *cut))
        })
        .collect();
    assert_eq!(
        published.iter().map(|(_, cut)| *cut).collect::<Vec<_>>(),
        [6, 7]
    );
    assert!(published.iter().all(|(index, _)| *index > sync));
    drop(events);
    drop(store);
    disk.crash();

    let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(
        success(recovered.submit(&id(PRODUCER), 1, first)),
        first_receipt
    );
    assert_eq!(
        success(recovered.submit(&last_writer, 1, last)),
        last_receipt
    );
    assert_eq!(
        recovered
            .snapshot(VIEW)
            .unwrap()
            .result
            .rows()
            .iter()
            .next()
            .unwrap()
            .0,
        &vec![Value::Int128(Some(1)), Value::Int128(Some(20))]
    );
    assert!(recovered.data_sync_widths().iter().all(|count| *count == 0));
    let mut next = request(30);
    next.expected_commit = Some(DecimalU64::new(7));
    let outcome = submit_group(
        &mut recovered,
        vec![GroupSubmission {
            origin: GroupOrigin::Producer(id(PRODUCER)),
            sequence: 2,
            request: next,
        }],
        |_, _, _, _| {},
    )
    .pop()
    .unwrap();
    assert_eq!(success(outcome).commit(), 8);
    assert_eq!(recovered.data_sync_widths()[0], 1);
    assert!(matches!(
        recovered.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    assert_eq!(recovered.data_sync_widths()[0], 1);
}

#[test]
fn an_uncertain_group_sync_acknowledges_none_and_reconciles_exact_retries() {
    let other = id("22222222-2222-4222-8222-222222222223");
    let seed = |disk: ModelFs| {
        let mut store = ready(disk);
        assert_eq!(
            success(store.register_producer(
                other.clone(),
                RegistrationDefinition {
                    label: "other".into()
                },
            ))
            .commit(),
            4
        );
        store
    };
    let mut first = request(10);
    first.expected_commit = Some(DecimalU64::new(4));
    let mut last = request(20);
    last.expected_commit = Some(DecimalU64::new(5));
    let group = || {
        vec![
            submission(id(PRODUCER), first.clone()),
            submission(other.clone(), last.clone()),
            submission(id(PRODUCER), first.clone()),
        ]
    };
    let baseline = ModelFs::new();
    let mut store = seed(baseline.clone());
    let start = baseline.trace().len();
    let receipts = submit_group(&mut store, group(), |_, _, _, _| {})
        .into_iter()
        .map(success)
        .collect::<Vec<_>>();
    let phases = baseline.trace()[start..].to_vec();
    drop(store);

    for prefix in ["before", "after"] {
        let operation = format!("{prefix}:sync:wal/wal-00000000000000000001.log");
        let offset = phases.iter().position(|step| step == &operation).unwrap();
        let disk = ModelFs::new();
        let mut writer = seed(disk.clone());
        let before_capacity = (
            writer.published_state_budget_bytes_estimate(),
            writer.published_active_wal_bytes(),
        );
        disk.fail_at(disk.trace().len() + offset);
        let outcomes = submit_group(&mut writer, group(), |_, _, _, _| {
            panic!("uncertain group published")
        });
        assert!(
            outcomes
                .iter()
                .all(|outcome| matches!(outcome, CommitOutcome::Unknown(_)))
        );
        assert_eq!(writer.lifecycle(), StoreLifecycle::Faulted);
        assert_eq!(writer.published_commit(), 4);
        assert!(writer.data_sync_widths().iter().all(|count| *count == 0));
        assert_eq!(
            (
                writer.published_state_budget_bytes_estimate(),
                writer.published_active_wal_bytes()
            ),
            before_capacity,
        );
        drop(writer);
        disk.crash();
        let mut recovered =
            EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        assert_eq!(
            recovered.published_commit(),
            if prefix == "before" { 4 } else { 6 }
        );
        assert_eq!(
            recovered.published_active_wal_bytes(),
            disk.files()["wal/wal-00000000000000000001.log"].len() as u64,
        );
        let actual = submit_group(&mut recovered, group(), |_, _, _, _| {})
            .into_iter()
            .map(success)
            .collect::<Vec<_>>();
        assert_eq!(actual, receipts);
        assert_eq!(recovered.published_commit(), 6);
    }
}

#[test]
fn group_sync_failure_withholds_refusals_that_depend_on_the_private_prefix() {
    let other = id("22222222-2222-4222-8222-222222222223");
    let seed = |disk: ModelFs| {
        let mut store = ready(disk);
        success(store.register_producer(
            other.clone(),
            RegistrationDefinition {
                label: "other".into(),
            },
        ));
        store
    };
    let first = Request {
        expected_commit: Some(DecimalU64::new(4)),
        ..request(10)
    };
    let second = Request {
        expected_commit: Some(DecimalU64::new(4)),
        ..request(20)
    };
    let requests = || {
        vec![
            submission(id(PRODUCER), first.clone()),
            submission(other.clone(), second.clone()),
        ]
    };
    let baseline = ModelFs::new();
    let mut store = seed(baseline.clone());
    let before = baseline.trace().len();
    submit_group(&mut store, requests(), |_, _, _, _| {});
    let offset = baseline.trace()[before..]
        .iter()
        .position(|point| point.starts_with("before:write:wal/"))
        .unwrap();
    let disk = ModelFs::new();
    let mut store = seed(disk.clone());
    disk.fail_at(disk.trace().len() + offset);
    let mut outcomes = submit_group(&mut store, requests(), |_, _, _, _| {
        panic!("failed write published")
    })
    .into_iter();
    assert!(matches!(outcomes.next(), Some(CommitOutcome::Unknown(_))));
    assert_eq!(rejection(outcomes.next().unwrap()), "WRITER_FAULTED");
    assert_eq!(store.published_commit(), 4);
    drop(store);
    disk.crash();
    let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(success(recovered.submit(&other, 1, second)).commit(), 5);
}

#[test]
fn group_boundary_preserves_checkpoint_rotation_and_same_producer_retries() {
    let disk = ModelFs::new();
    let mut store = ready(disk.clone());
    let other = id("22222222-2222-4222-8222-222222222223");
    success(store.register_producer(
        other.clone(),
        RegistrationDefinition {
            label: "group writer".into(),
        },
    ));
    let third = id("22222222-2222-4222-8222-222222222224");
    success(store.register_producer(
        third.clone(),
        RegistrationDefinition {
            label: "third writer".into(),
        },
    ));
    drop(store);
    let options = StoreOptions {
        checkpoint_commits: 7,
        ..StoreOptions::default()
    };
    let mut store = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    let with_cut = |amount, cut| Request {
        expected_commit: Some(DecimalU64::new(cut)),
        ..request(amount)
    };
    let mut cuts = Vec::new();
    let start = disk.trace().len();
    let mut outcomes = submit_group(
        &mut store,
        vec![
            submission(id(PRODUCER), with_cut(10, 5)),
            submission(other.clone(), with_cut(20, 6)),
            submission(third, with_cut(30, 7)),
        ],
        |store, _, receipt, _| {
            cuts.push((
                receipt.commit(),
                store.checkpoint_generation().checkpoint.commit.get(),
            ));
        },
    )
    .into_iter();
    assert_eq!(success(outcomes.next().unwrap()).commit(), 6);
    let committed = success(outcomes.next().unwrap());
    assert_eq!(committed.commit(), 7);
    assert_eq!(success(outcomes.next().unwrap()).commit(), 8);
    assert_eq!(cuts, [(6, 0), (7, 0), (8, 7)]);
    assert_eq!(
        disk.trace()[start..]
            .iter()
            .filter(|step| *step == "before:sync:wal/wal-00000000000000000001.log")
            .count(),
        1
    );

    let outcome = submit_group(
        &mut store,
        vec![
            submission(other.clone(), with_cut(20, 6)),
            submission(other.clone(), with_cut(30, 8)),
            GroupSubmission {
                sequence: 2,
                ..submission(other, with_cut(40, 8))
            },
        ],
        |_, index, _, _| assert_eq!(index, 2),
    );
    let mut outcome = outcome.into_iter();
    assert_eq!(success(outcome.next().unwrap()), committed);
    assert_eq!(rejection(outcome.next().unwrap()), "IDEMPOTENCY_CONFLICT");
    assert_eq!(success(outcome.next().unwrap()).commit(), 9);
    let snapshot = store.snapshot(VIEW).unwrap();
    drop(store);
    disk.crash();
    let recovered = EngineStore::open_with_fs(disk, options).unwrap();
    assert_eq!(recovered.published_commit(), 9);
    assert_eq!(recovered.snapshot(VIEW).unwrap().result, snapshot.result);
}
