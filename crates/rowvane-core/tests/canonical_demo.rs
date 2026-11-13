mod database_support;
use database_support::*;
use rowvane_core::{Row, Value, limits::Limits};
fn aggregate(segment: &str, sum: i128, count: i128, priced: i128) -> (Row, i128) {
    (
        vec![
            t(segment),
            Value::Int128(Some(sum)),
            Value::Int128(Some(count)),
            Value::Int128(Some(priced)),
        ],
        1,
    )
}

#[test]
fn complete_s0_to_s5_story_matches_hand_computed_results_after_every_batch() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
    seed_demo(&mut db);
    let states = vec![
        (
            None,
            vec![
                aggregate("Business", 20000, 2, 1),
                aggregate("Retail", 20000, 3, 3),
            ],
        ),
        (
            Some(batch(vec![upsert(ORDERS, order(102, 1, Some(4500)))])),
            vec![
                aggregate("Business", 20000, 2, 1),
                aggregate("Retail", 21500, 3, 3),
            ],
        ),
        (
            Some(batch(vec![upsert(CUSTOMERS, vec![i(1), t("Business")])])),
            vec![
                aggregate("Business", 36500, 4, 3),
                aggregate("Retail", 5000, 1, 1),
            ],
        ),
        (
            Some(batch(vec![delete(ORDERS, 103)])),
            vec![
                aggregate("Business", 16500, 3, 2),
                aggregate("Retail", 5000, 1, 1),
            ],
        ),
        (
            Some(batch(vec![
                upsert(CUSTOMERS, vec![i(3), t("Business")]),
                upsert(ORDERS, order(104, 3, Some(6000))),
            ])),
            vec![aggregate("Business", 22500, 4, 3)],
        ),
        (
            Some(batch(vec![insert(CUSTOMERS, vec![i(99), t("Business")])])),
            vec![aggregate("Business", 29500, 5, 4)],
        ),
    ];
    for (index, (batch, want)) in states.into_iter().enumerate() {
        if let Some(batch) = batch {
            db.apply_batch(&batch).unwrap();
        }
        let snapshot = db.snapshot(VIEW).unwrap();
        let actual: Vec<_> = snapshot
            .result
            .rows()
            .iter()
            .map(|(r, w)| (r.clone(), *w))
            .collect();
        assert_eq!(actual, want, "S{index}");
        assert_eq!(snapshot.commit, db.commit());
    }
}
