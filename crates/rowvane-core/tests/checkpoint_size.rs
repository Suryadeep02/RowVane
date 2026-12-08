mod checkpoint_support;
mod storage_support;
use checkpoint_support::*;
use rowvane_core::{Identifier, Value, database::Mutation, durable::*, storage::*};
use std::collections::BTreeMap;
fn ok(outcome: CommitOutcome) {
    assert!(
        matches!(outcome, CommitOutcome::Committed(_)),
        "{outcome:?}"
    );
}

fn create_items(store: &mut EngineStore<storage_support::ModelFs>) {
    let snapshot = fixture().snapshot_state().unwrap();
    let Transition::Catalog(table) = &snapshot.catalog[0] else {
        panic!("table record");
    };
    let CatalogDefinition::Table(definition) = &table.definition else {
        panic!("table definition");
    };
    ok(store.create_table(id(TABLE), definition.clone()));
}

fn long_view_sql(column: &str) -> String {
    format!("SELECT {column} FROM items /* {} */", "x".repeat(30_000))
}

#[test]
fn lifecycle_stale_cut_and_generation_refuse_before_request_staging() {
    let disk = storage_support::ModelFs::new();
    let mut options = StoreOptions::default();
    options.limits.max_staged_bytes = 100_000;
    let mut store = EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), options).unwrap();
    create_items(&mut store);
    ok(
        store.apply_view_lifecycle(ViewLifecycleRequest::Build(BuildViewRequest {
            operation_id: id("92000000-0000-4000-8000-000000000001"),
            view_id: id(VIEW),
            name: Identifier::new("test", false).unwrap(),
            sql: "SELECT id FROM items".into(),
            expected_commit: None,
        })),
    );
    let original = store.snapshot(VIEW).unwrap();
    let files = disk.files();
    let replace = ReplaceViewRequest {
        operation_id: id("92000000-0000-4000-8000-000000000002"),
        view_id: id(VIEW),
        expected_generation: DecimalU64::new(1),
        sql: long_view_sql("note"),
        expected_commit: Some(DecimalU64::new(2)),
    };
    let build = BuildViewRequest {
        operation_id: id("92000000-0000-4000-8000-000000000003"),
        view_id: id("92000000-0000-4000-8000-000000000004"),
        name: Identifier::new("next_view", false).unwrap(),
        sql: long_view_sql("id"),
        expected_commit: Some(DecimalU64::new(1)),
    };
    for (request, expected) in [
        (
            ViewLifecycleRequest::Replace(ReplaceViewRequest {
                expected_generation: DecimalU64::new(2),
                ..replace.clone()
            }),
            "VIEW_GENERATION_STALE",
        ),
        (
            ViewLifecycleRequest::Replace(ReplaceViewRequest {
                expected_commit: Some(DecimalU64::new(1)),
                ..replace.clone()
            }),
            "CONFLICT",
        ),
        (ViewLifecycleRequest::Build(build), "CONFLICT"),
        (ViewLifecycleRequest::Replace(replace), "MEMORY_LIMIT"),
    ] {
        let result = store.apply_view_lifecycle(request);
        assert!(
            matches!(&result, CommitOutcome::Rejected(error) if error.code == expected),
            "{result:?}"
        );
        assert_eq!(store.snapshot(VIEW).unwrap(), original);
        assert_eq!(disk.files(), files);
    }
}

#[test]
fn a_lifecycle_checkpoint_cannot_make_the_same_budget_unable_to_reopen() {
    lifecycle_checkpoint_with_staging_budget(1, 1_070_000, true);
    lifecycle_checkpoint_with_staging_budget(16, 1_550_000, false);
}

fn lifecycle_checkpoint_with_staging_budget(views: u64, budget: u64, expect_completion: bool) {
    let disk = storage_support::ModelFs::new();
    let mut options = StoreOptions::default();
    options.limits.max_staged_bytes = budget;
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), options.clone()).unwrap();
    create_items(&mut store);
    let view_id = |index| id(&format!("93000000-0000-4000-8000-{index:012x}"));
    let operation_id = |index| id(&format!("94000000-0000-4000-8000-{index:012x}"));
    let replacement = |index| {
        ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: operation_id(views + index),
            view_id: view_id(index),
            expected_generation: DecimalU64::new(1),
            sql: long_view_sql("note"),
            expected_commit: None,
        })
    };
    for index in 0..views {
        let build = ViewLifecycleRequest::Build(BuildViewRequest {
            operation_id: operation_id(index),
            view_id: view_id(index),
            name: Identifier::new(&format!("view_{index}"), false).unwrap(),
            sql: long_view_sql("id"),
            expected_commit: None,
        });
        ok(store.apply_view_lifecycle(build));
    }
    for index in 0..views {
        ok(store.apply_view_lifecycle(replacement(index)));
    }
    let snapshots = |store: &EngineStore<storage_support::ModelFs>| {
        (0..views)
            .map(|index| store.snapshot(view_id(index).as_str()).unwrap())
            .collect::<Vec<_>>()
    };
    let expected = snapshots(&store);
    let cut = 1 + views * 2;
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    assert_eq!(store.recovery_report().replayed_frames, cut);
    let before = disk.files();
    let replayed_frames = match store.checkpoint() {
        CheckpointOutcome::Completed(_) if expect_completion => 0,
        CheckpointOutcome::Rejected(error) if error.code == "CHECKPOINT_RECOVERY_LIMIT" => {
            assert!(
                !expect_completion,
                "checkpoint for {views} views should fit at {budget} bytes"
            );
            assert_eq!(store.lifecycle(), StoreLifecycle::Ready);
            assert_eq!(disk.files(), before);
            ok(store.apply_view_lifecycle(replacement(views - 1)));
            cut
        }
        other => panic!("checkpoint must complete or reject before authority changes: {other:?}"),
    };
    drop(store);
    disk.crash();
    let reopened = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    assert_eq!(snapshots(&reopened), expected);
    assert_eq!(reopened.recovery_report().replayed_frames, replayed_frames);
    drop(reopened);
    options.limits.max_staged_bytes = 8_000_000;
    let mut store = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    let result = store.checkpoint();
    assert!(
        matches!(result, CheckpointOutcome::Completed(_)),
        "{result:?}"
    );
    drop(store);
    disk.crash();
    let reopened = EngineStore::open_with_fs(disk, options).unwrap();
    assert_eq!(snapshots(&reopened), expected);
    assert_eq!(reopened.recovery_report().replayed_frames, 0);
}

#[test]
fn lifecycle_store_replays_a_loaded_build_and_sizes_only_the_retained_replacement() {
    let disk = storage_support::ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    create_items(&mut store);
    ok(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "writer".into(),
        },
    ));
    ok(store.submit(
        &id(PRODUCER),
        1,
        Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: vec![
                Mutation::Insert {
                    table_id: TABLE.into(),
                    row: vec![Value::Text(None), Value::Int64(Some(7))],
                },
                Mutation::Insert {
                    table_id: TABLE.into(),
                    row: vec![Value::Text(None), Value::Int64(Some(8))],
                },
            ],
        },
    ));
    let checkpoint = |store: &mut EngineStore<storage_support::ModelFs>, is_lifecycle: bool| {
        let CheckpointOutcome::Completed(report) = store.checkpoint() else {
            panic!("checkpoint");
        };
        let files = disk.files();
        let bytes = &files[&StorageFile::Checkpoint(report.cut).relative()];
        assert_eq!(report.bytes, bytes.len() as u64);
        assert_eq!(
            u16::from_le_bytes(bytes[8..10].try_into().unwrap()),
            1 + u16::from(is_lifecycle)
        );
    };
    checkpoint(&mut store, false);
    let build = ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: id("90000000-0000-4000-8000-000000000001"),
        view_id: id(VIEW),
        name: Identifier::new("loaded", false).unwrap(),
        sql: "SELECT note FROM items".into(),
        expected_commit: Some(DecimalU64::new(3)),
    });
    let CommitOutcome::Committed(created) = store.apply_view_lifecycle(build.clone()) else {
        panic!("loaded build");
    };
    assert_eq!(created.commit(), 4);
    let before = store.snapshot(VIEW).unwrap();
    assert_eq!(
        before.result.rows(),
        &BTreeMap::from([(vec![Value::Text(None)], 2)])
    );
    drop(store);
    disk.crash();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.recovery_report().replayed_frames, 1);
    assert_eq!(store.snapshot(VIEW).unwrap(), before);
    for (generation, operation_id, sql) in [
        (
            1,
            "90000000-0000-4000-8000-000000000002",
            "SELECT id FROM items",
        ),
        (
            2,
            "90000000-0000-4000-8000-000000000003",
            "SELECT COUNT(*) AS row_count, SUM(id) AS total FROM items",
        ),
    ] {
        let replace = ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: id(operation_id),
            view_id: id(VIEW),
            expected_generation: DecimalU64::new(generation),
            sql: sql.into(),
            expected_commit: Some(DecimalU64::new(store.published_commit())),
        });
        let CommitOutcome::Committed(receipt) = store.apply_view_lifecycle(replace.clone()) else {
            panic!("replacement generation {generation}");
        };
        checkpoint(&mut store, true);
        drop(store);
        disk.crash();
        store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        assert_eq!(store.recovery_report().replayed_frames, 0);
        assert!(
            matches!(store.apply_view_lifecycle(replace), CommitOutcome::Committed(retry) if retry == receipt)
        );
        assert_eq!(store.snapshot(VIEW).unwrap().generation, generation + 1);
    }
    assert!(
        matches!(store.apply_view_lifecycle(build), CommitOutcome::Committed(retry) if retry == created)
    );
    let current = store.snapshot(VIEW).unwrap();
    assert_eq!(current.commit, 6);
    assert_eq!(current.generation, 3);
    assert_eq!(
        current.result.rows(),
        &BTreeMap::from([(vec![Value::Int128(Some(2)), Value::Int128(Some(15))], 1)])
    );
}
#[test]
fn exact_size_tracks_escaping_nulls_latest_body_replacement_and_decimal_widths_across_reopen() {
    let disk = storage_support::ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    let snapshot = fixture().snapshot_state().unwrap();
    for transition in &snapshot.catalog {
        let Transition::Catalog(p) = transition else {
            panic!()
        };
        match &p.definition {
            CatalogDefinition::Table(t) => ok(store.create_table(p.catalog_id.clone(), t.clone())),
            CatalogDefinition::View(v) => {
                ok(store.register_view(p.catalog_id.clone(), v.name.clone(), v.sql.clone()))
            }
        }
    }
    ok(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "é雪\n\"\\\u{0001}".into(),
        },
    ));
    let other = id("99999999-9999-4999-8999-999999999999");
    ok(store.register_producer(
        other.clone(),
        RegistrationDefinition {
            label: "other".into(),
        },
    ));
    for sequence in 1..=108 {
        let operations = if sequence <= 101 {
            vec![Mutation::Insert {
                table_id: TABLE.into(),
                row: vec![
                    if sequence % 3 == 0 {
                        Value::Text(None)
                    } else {
                        Value::Text(Some(format!("雪\\\n\"{sequence}\u{0000}")))
                    },
                    Value::Int64(Some(sequence)),
                ],
            }]
        } else if sequence == 102 {
            vec![Mutation::Upsert {
                table_id: TABLE.into(),
                row: vec![
                    Value::Text(Some("replacement\t".repeat(200))),
                    Value::Int64(Some(1)),
                ],
            }]
        } else if sequence == 103 {
            vec![Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Int64(Some(2)),
            }]
        } else {
            vec![]
        };
        ok(store.submit(
            &id(PRODUCER),
            sequence as u64,
            Request {
                schema_versions: Default::default(),
                expected_commit: Some(DecimalU64::new(store.published_commit())),
                operations,
            },
        ));
        let report = match store.checkpoint() {
            CheckpointOutcome::Completed(r) => r,
            other => panic!("sequence={sequence}: {other:?}"),
        };
        assert_eq!(
            report.bytes,
            disk.files()[&StorageFile::Checkpoint(report.cut).relative()].len() as u64
        );
        if sequence == 50 {
            drop(store);
            store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        }
    }
    ok(store.submit(
        &other,
        1,
        Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: vec![],
        },
    ));
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    // A further catalog record after populated-state recovery has no base rows.
    let mut table = match &snapshot.catalog[0] {
        Transition::Catalog(p) => match &p.definition {
            CatalogDefinition::Table(t) => t.clone(),
            _ => panic!(),
        },
        _ => panic!(),
    };
    table.name = Identifier::new("empty_later", false).unwrap();
    ok(store.create_table(id("88888888-8888-4888-8888-888888888888"), table));
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
}
