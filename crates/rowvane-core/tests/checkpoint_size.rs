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

#[test]
fn lifecycle_store_replays_a_loaded_build_and_sizes_only_the_retained_replacement() {
    let disk = storage_support::ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    let snapshot = fixture().snapshot_state().unwrap();
    let Transition::Catalog(table) = &snapshot.catalog[0] else {
        panic!("table record");
    };
    let CatalogDefinition::Table(definition) = &table.definition else {
        panic!("table definition");
    };
    ok(store.create_table(id(TABLE), definition.clone()));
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
