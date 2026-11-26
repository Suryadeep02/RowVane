mod checkpoint_support;
mod storage_support;
use checkpoint_support::*;
use rowvane_core::{Identifier, Value, database::Mutation, durable::*, storage::*};
fn ok(outcome: CommitOutcome) {
    assert!(
        matches!(outcome, CommitOutcome::Committed(_)),
        "{outcome:?}"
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
