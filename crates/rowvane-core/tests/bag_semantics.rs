use rowvane_core::{
    Row, Value,
    bag::{Delta, Relation},
};

fn row(s: &str) -> Row {
    vec![Value::Text(Some(s.into()))]
}
fn delta(entries: &[(&str, i128)]) -> Delta {
    let mut d = Delta::default();
    for (s, w) in entries {
        d.add(row(s), *w).unwrap();
    }
    d
}

#[test]
fn collisions_retain_multiplicity_when_one_copy_is_deleted() {
    let old = Relation::default().apply(&delta(&[("same", 2)])).unwrap();
    let new = old.apply(&delta(&[("same", -1)])).unwrap();
    assert_eq!(new.rows().get(&row("same")), Some(&1));
    assert_eq!(old.rows().get(&row("same")), Some(&2));
    assert_eq!(old.total_multiplicity().unwrap(), 2);
    assert_eq!(new.total_multiplicity().unwrap(), 1);
}

#[test]
fn opposite_weights_cancel_and_last_retraction_removes_row() {
    let d = delta(&[("x", 1), ("x", -1), ("ignored", 0)]);
    assert_eq!(d.iter().count(), 0);
    let old = Relation::default().apply(&delta(&[("x", 1)])).unwrap();
    assert!(old.apply(&delta(&[("x", -1)])).unwrap().rows().is_empty());
}

#[test]
fn negative_final_multiplicity_rejects_the_complete_candidate() {
    let old = Relation::default().apply(&delta(&[("a", 1)])).unwrap();
    let before = old.clone();
    let err = old.apply(&delta(&[("a", 1), ("z", -1)])).unwrap_err();
    assert_eq!(err.code, "NEGATIVE_MULTIPLICITY");
    assert_eq!(old, before);
    assert_eq!(old.total_multiplicity().unwrap(), 1);
}

#[test]
fn exact_totals_recover_after_multiple_carries_and_retractions() {
    let max = i128::MAX;
    let largest_exact = Relation::default()
        .apply(&delta(&[("a", max), ("b", max), ("c", 1)]))
        .unwrap();
    assert_eq!(largest_exact.total_multiplicity().unwrap(), u128::MAX);
    let wrapped = largest_exact.apply(&delta(&[("c", 1)])).unwrap();
    assert_eq!(
        wrapped.total_multiplicity().unwrap_err().code,
        "NUMERIC_OVERFLOW"
    );
    let wider = wrapped
        .apply(&delta(&[("d", max), ("e", max), ("f", max)]))
        .unwrap();
    assert_eq!(
        wider.total_multiplicity().unwrap_err().code,
        "NUMERIC_OVERFLOW"
    );
    let exact_again = wider
        .apply(&delta(&[("a", -max), ("b", -max), ("c", -2), ("d", -max)]))
        .unwrap();
    assert_eq!(exact_again.total_multiplicity().unwrap(), u128::MAX - 1);
    let empty = exact_again
        .apply(&delta(&[("e", -max), ("f", -max)]))
        .unwrap();
    assert_eq!(empty.total_multiplicity().unwrap(), 0);
    assert_eq!(largest_exact.total_multiplicity().unwrap(), u128::MAX);
    assert_eq!(
        wider.total_multiplicity().unwrap_err().code,
        "NUMERIC_OVERFLOW"
    );
}

#[test]
fn consolidation_overflow_preserves_original_delta() {
    let mut d = delta(&[("x", i128::MAX)]);
    let before = d.clone();
    assert_eq!(d.add(row("x"), 1).unwrap_err().code, "NUMERIC_OVERFLOW");
    assert_eq!(d, before);
}

#[test]
fn committed_count_overflow_rejects_without_changing_old_root() {
    let old = Relation::default()
        .apply(&delta(&[("x", i128::MAX)]))
        .unwrap();
    assert!(old.apply(&delta(&[("x", 1)])).is_err());
    assert_eq!(old.rows().get(&row("x")), Some(&i128::MAX));
}

#[test]
fn weighted_products_are_exact_and_checked_including_minimum_negation() {
    let d = delta(&[("a", -2), ("b", 3)]).scaled(-3).unwrap();
    let weights: Vec<_> = d.iter().map(|(_, w)| *w).collect();
    assert_eq!(weights, vec![6, -9]);
    assert!(delta(&[("x", i128::MIN)]).scaled(-1).is_err());
    assert!(delta(&[("x", i128::MAX)]).scaled(2).is_err());
    assert_eq!(d.scaled(0).unwrap().iter().count(), 0);
}

#[test]
fn signed_delta_may_be_negative_but_committed_relation_may_not() {
    let d = delta(&[("retract", -1)]);
    assert_eq!(*d.iter().next().unwrap().1, -1);
    assert!(Relation::default().apply(&d).is_err());
}
