mod database_support;
use database_support::*;
use rowvane_core::{
    Value,
    database::{Batch, Mutation},
    limits::Limits,
};

#[test]
fn point_writes_copy_one_base_page_and_keep_the_pinned_cut() {
    let mut db = orders(Limits::default());
    db.apply_batch(&batch(
        (0..1_000)
            .map(|id| insert(ORDERS, order(id, 7, Some(1))))
            .collect(),
    ))
    .unwrap();
    let pinned = db.clone();
    let change = batch(vec![upsert(ORDERS, order(517, 7, Some(2)))]);
    let receipt = db.apply_batch(&change).unwrap();
    assert!(receipt.staged_base_rows_copied > 0);
    assert!(receipt.staged_base_rows_copied <= 64, "{receipt:?}");
    assert!(std::ptr::eq(
        pinned.table_rows(ORDERS).unwrap().get(&i(518)).unwrap(),
        db.table_rows(ORDERS).unwrap().get(&i(518)).unwrap(),
    ));
    assert_eq!(
        pinned.table_rows(ORDERS).unwrap().get(&i(517)),
        Some(&order(517, 7, Some(1)))
    );
    assert_eq!(
        db.table_rows(ORDERS).unwrap().get(&i(517)),
        Some(&order(517, 7, Some(2)))
    );
    let noop = db.apply_batch(&change).unwrap();
    assert_eq!(noop.staged_base_rows_copied, 0);
}

#[test]
fn insert_upsert_delete_and_late_duplicate_are_ordered_and_atomic() {
    let mut db = orders(Limits::default());
    db.apply_batch(&batch(vec![insert(ORDERS, order(1, 7, Some(10)))]))
        .unwrap();
    db.apply_batch(&batch(vec![upsert(ORDERS, order(1, 7, Some(20)))]))
        .unwrap();
    assert_eq!(
        db.table_rows(ORDERS).unwrap().get(&i(1)),
        Some(&order(1, 7, Some(20)))
    );
    let before = db.base_snapshot().unwrap();
    let commit = db.commit();
    assert_eq!(
        db.apply_batch(&batch(vec![
            insert(ORDERS, order(2, 7, Some(1))),
            insert(ORDERS, order(1, 7, Some(30)))
        ]))
        .unwrap_err()
        .code,
        "DUPLICATE_KEY"
    );
    assert_eq!(db.base_snapshot().unwrap(), before);
    assert_eq!(db.commit(), commit);
    db.apply_batch(&batch(vec![delete(ORDERS, 1)])).unwrap();
    assert!(db.table_rows(ORDERS).unwrap().is_empty());
}

#[test]
fn net_noops_advance_commit_but_not_normalized_changes() {
    let mut db = orders(Limits::default());
    let before = db.commit();
    let receipt = db
        .apply_batch(&batch(vec![
            insert(ORDERS, order(1, 7, Some(1))),
            upsert(ORDERS, order(1, 8, Some(2))),
            delete(ORDERS, 1),
        ]))
        .unwrap();
    assert_eq!(receipt.commit, before + 1);
    assert_eq!(receipt.changed_key_count, 0);
    assert!(db.table_rows(ORDERS).unwrap().is_empty());
    let receipt = db.apply_batch(&batch(vec![delete(ORDERS, 999)])).unwrap();
    assert_eq!(receipt.changed_key_count, 0);
    db.apply_batch(&batch(vec![upsert(ORDERS, order(1, 7, Some(1)))]))
        .unwrap();
    assert_eq!(
        db.apply_batch(&batch(vec![upsert(ORDERS, order(1, 7, Some(1)))]))
            .unwrap()
            .changed_key_count,
        0
    );
}

#[test]
fn invalid_late_row_wrong_delete_type_and_stale_expected_commit_leave_all_tables_unchanged() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    let before = db.base_snapshot().unwrap();
    let commit = db.commit();
    let invalid = vec![i(2), i(7), t("wrong")];
    assert!(
        db.apply_batch(&batch(vec![
            insert(CUSTOMERS, vec![i(7), t("A")]),
            insert(ORDERS, invalid)
        ]))
        .is_err()
    );
    assert_eq!(db.base_snapshot().unwrap(), before);
    assert_eq!(db.commit(), commit);
    assert!(
        db.apply_batch(&batch(vec![Mutation::Delete {
            table_id: ORDERS.into(),
            key: Value::Text(Some("2".into()))
        }]))
        .is_err()
    );
    let stale = Batch {
        expected_commit: Some(commit - 1),
        operations: vec![insert(ORDERS, order(1, 7, Some(1)))],
    };
    assert_eq!(db.apply_batch(&stale).unwrap_err().code, "CONFLICT");
    assert_eq!(db.commit(), commit);
}

#[test]
fn final_row_limit_allows_replacement_set_but_rejects_growth_atomically() {
    let mut db = orders(Limits {
        max_rows_per_table: 1,
        ..Limits::default()
    });
    db.apply_batch(&batch(vec![insert(ORDERS, order(1, 7, Some(1)))]))
        .unwrap();
    let before = db.base_snapshot().unwrap();
    let commit = db.commit();
    assert_eq!(
        db.apply_batch(&batch(vec![insert(ORDERS, order(2, 7, Some(1)))]))
            .unwrap_err()
            .code,
        "ROW_LIMIT"
    );
    assert_eq!(db.base_snapshot().unwrap(), before);
    assert_eq!(db.commit(), commit);
    db.apply_batch(&batch(vec![
        insert(ORDERS, order(2, 7, Some(1))),
        delete(ORDERS, 1),
    ]))
    .unwrap();
    assert_eq!(db.table_rows(ORDERS).unwrap().len(), 1);
    assert!(db.table_rows(ORDERS).unwrap().contains_key(&i(2)));
}

#[test]
fn view_failure_rolls_back_other_views_base_rows_and_commit() {
    let mut db = orders(Limits {
        max_groups: 1,
        ..Limits::default()
    });
    db.register_view(VIEW, id("projection"), "SELECT id FROM orders")
        .unwrap();
    db.register_view(
        VIEW2,
        id("grouped"),
        "SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id",
    )
    .unwrap();
    let before1 = db.snapshot(VIEW).unwrap();
    let before2 = db.snapshot(VIEW2).unwrap();
    let base = db.base_snapshot().unwrap();
    assert_eq!(
        db.apply_batch(&batch(vec![
            insert(ORDERS, order(1, 1, Some(1))),
            insert(ORDERS, order(2, 2, Some(1)))
        ]))
        .unwrap_err()
        .code,
        "GROUP_LIMIT"
    );
    assert_eq!(db.snapshot(VIEW).unwrap(), before1);
    assert_eq!(db.snapshot(VIEW2).unwrap(), before2);
    assert_eq!(db.base_snapshot().unwrap(), base);
}

#[test]
fn late_registration_refuses_without_reset_and_exact_create_retry_keeps_receipt() {
    let mut db = orders(Limits::default());
    let receipt = db
        .register_view(VIEW, id("projection"), "SELECT id FROM orders")
        .unwrap();
    db.apply_batch(&batch(vec![insert(ORDERS, order(1, 7, Some(1)))]))
        .unwrap();
    let before = db.snapshot(VIEW).unwrap();
    assert_eq!(
        db.register_view(VIEW, id("projection"), "SELECT id FROM orders")
            .unwrap(),
        receipt
    );
    assert_eq!(
        db.register_view(VIEW2, id("later"), "SELECT customer_id FROM orders")
            .unwrap_err()
            .code,
        "VIEW_REQUIRES_EMPTY_INPUT"
    );
    assert_eq!(db.snapshot(VIEW).unwrap(), before);
    assert!(db.snapshot(VIEW2).is_err());
}

#[test]
fn stale_prepared_candidate_cannot_replace_newer_published_state() {
    let mut db = orders(Limits::default());
    let old = db
        .prepare(&batch(vec![insert(ORDERS, order(1, 7, Some(1)))]))
        .unwrap();
    db.apply_batch(&batch(vec![insert(ORDERS, order(2, 7, Some(2)))]))
        .unwrap();
    let before = db.base_snapshot().unwrap();
    assert_eq!(db.publish(old).unwrap_err().code, "CONFLICT");
    assert_eq!(db.base_snapshot().unwrap(), before);
}

#[test]
fn batch_and_work_limits_reject_without_advancing_the_root() {
    let mut db = orders(Limits {
        max_batch_ops: 1,
        ..Limits::default()
    });
    let commit = db.commit();
    assert_eq!(
        db.apply_batch(&batch(vec![delete(ORDERS, 1), delete(ORDERS, 2)]))
            .unwrap_err()
            .code,
        "BATCH_LIMIT"
    );
    assert_eq!(db.commit(), commit);
    let mut db = orders(Limits {
        max_work: 7,
        ..Limits::default()
    });
    let commit = db.commit();
    assert_eq!(
        db.apply_batch(&batch(
            (1..=3)
                .map(|key| insert(ORDERS, order(key, 7, Some(1))))
                .collect()
        ))
        .unwrap_err()
        .code,
        "WORK_LIMIT"
    );
    assert_eq!(db.commit(), commit);
}

#[test]
fn prepared_state_from_an_unrelated_database_is_not_publishable() {
    let first = orders(Limits::default());
    let mut other = orders(Limits::default());
    let candidate = first
        .prepare(&batch(vec![insert(ORDERS, order(1, 7, Some(1)))]))
        .unwrap();
    assert_eq!(other.publish(candidate).unwrap_err().code, "CONFLICT");
    assert!(other.table_rows(ORDERS).unwrap().is_empty());
}

#[test]
fn canonical_catalog_ids_and_normalized_names_are_not_silently_reused() {
    use rowvane_core::{DataType, database::Database};
    let mut db = Database::new(Limits::default());
    let s = schema(&[("id", DataType::Int64, false)]);
    assert_eq!(
        db.create_table("not-a-uuid", id("items"), s.clone())
            .unwrap_err()
            .code,
        "INVALID_ID"
    );
    assert_eq!(db.commit(), 0);
    let receipt = db.create_table(ORDERS, id("Items"), s.clone()).unwrap();
    assert_eq!(
        db.create_table(ORDERS, id("items"), s.clone()).unwrap(),
        receipt
    );
    assert!(db.create_table(CUSTOMERS, id("ITEMS"), s).is_err());
    assert_eq!(db.commit(), receipt.commit);
}

#[test]
fn estimated_state_and_staging_memory_limits_leave_the_original_state_intact() {
    use rowvane_core::{DataType, database::Database};
    let mut db = Database::new(Limits {
        max_state_bytes: 4_096,
        ..Limits::default()
    });
    db.create_table(
        ORDERS,
        id("notes"),
        schema(&[
            ("id", DataType::Int64, false),
            ("body", DataType::Text, true),
        ]),
    )
    .unwrap();
    let commit = db.commit();
    assert_eq!(
        db.apply_batch(&batch(vec![insert(
            ORDERS,
            vec![i(1), t(&"x".repeat(8_192))]
        )]))
        .unwrap_err()
        .code,
        "MEMORY_LIMIT"
    );
    assert_eq!(db.commit(), commit);
    assert!(db.table_rows(ORDERS).unwrap().is_empty());
    let mut db = orders(Limits {
        max_staged_bytes: 3_000,
        ..Limits::default()
    });
    let commit = db.commit();
    assert_eq!(
        db.apply_batch(&batch(
            (1..=5)
                .map(|key| insert(ORDERS, order(key, 7, Some(1))))
                .collect()
        ))
        .unwrap_err()
        .code,
        "MEMORY_LIMIT"
    );
    assert_eq!(db.commit(), commit);
    assert!(db.table_rows(ORDERS).unwrap().is_empty());
}

#[test]
fn projection_copies_only_the_changed_result_page() {
    let mut db = orders(Limits::default());
    db.register_view(VIEW, id("amounts"), "SELECT id, amount_minor FROM orders")
        .unwrap();
    db.apply_batch(&batch(
        (0..1_000)
            .map(|key| insert(ORDERS, order(key, 7, None)))
            .collect(),
    ))
    .unwrap();
    let held = db.snapshot(VIEW).unwrap();
    let receipt = db
        .apply_batch(&batch(vec![upsert(ORDERS, order(531, 7, Some(9)))]))
        .unwrap();
    assert!(receipt.staged_result_rows_copied > 0);
    assert!(receipt.staged_result_rows_copied <= 128, "{receipt:?}");
    assert_eq!(held.result.rows().get(&vec![i(531), i(9)]), None);
    assert_eq!(
        db.snapshot_ref(VIEW)
            .unwrap()
            .result
            .rows()
            .get(&vec![i(531), i(9)]),
        Some(&1)
    );
    assert_eq!(db.snapshot_ref(VIEW).unwrap().result.rows().len(), 1_000);
}

#[test]
fn loaded_join_handles_many_singleton_buckets_at_the_default_budget() {
    use rowvane_core::{DataType, database::Database};

    let mut db = Database::new(Limits::default());
    let key = schema(&[("id", DataType::Int64, false)]);
    db.create_table(ORDERS, id("facts"), key.clone()).unwrap();
    db.create_table(CUSTOMERS, id("labels"), key).unwrap();
    for start in (0..100_000).step_by(1_000) {
        db.apply_batch(&batch(
            (start..start + 1_000)
                .map(|key| insert(ORDERS, vec![i(key)]))
                .collect(),
        ))
        .unwrap();
    }
    db.build_view(
        VIEW,
        id("matches"),
        "SELECT facts.id FROM facts JOIN labels ON facts.id = labels.id",
        None,
    )
    .unwrap();
    assert_eq!(db.commit(), 103);
    assert!(db.snapshot_ref(VIEW).unwrap().result.rows().is_empty());
}
