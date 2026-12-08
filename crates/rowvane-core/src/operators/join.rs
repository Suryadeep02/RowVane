use super::WorkBudget;
use crate::{
    Column, Error, Result, Row, Value,
    bag::{Delta, Relation},
    paged_map::PagedMap,
    sql::Join,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Bucket {
    rows: Relation,
    weight: i128,
}

impl Bucket {
    fn bytes(&self, key: &Value) -> u64 {
        crate::memory::value(key)
            .saturating_add(std::mem::size_of::<Relation>() as u64 + 64)
            .saturating_add(self.rows.bytes())
    }

    fn restore(
        &mut self,
        row: &Row,
        state: &mut super::RebuildBudget,
        work: &mut WorkBudget,
    ) -> Result<()> {
        self.rows.restore_add(row.clone(), 1, state, work)?;
        self.weight = self.weight.checked_add(1).ok_or_else(bucket_overflow)?;
        Ok(())
    }
}

fn bucket_overflow() -> Error {
    Error::new("NUMERIC_OVERFLOW", "join bucket count overflow")
}

fn check_bucket_weight(weight: i128, limit: usize) -> Result<()> {
    if weight > limit as i128 {
        return Err(Error::new(
            "JOIN_BUCKET_LIMIT",
            "candidate join bucket exceeds limit",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Arrangement {
    key_column: usize,
    width: usize,
    buckets: PagedMap<Value, Bucket>,
}
impl Arrangement {
    pub(crate) fn restore_row(
        &mut self,
        row: &Row,
        state: &mut super::RebuildBudget,
    ) -> Result<()> {
        let key = self.key(row)?;
        if key.is_null() {
            return Ok(());
        }
        let mut work = state.work();
        work.reserve_bytes(
            crate::memory::row(row)
                .saturating_add(crate::memory::value(key))
                .saturating_add(160),
        )?;
        if self.buckets.update_build(key, |bucket| {
            bucket.restore(row, state, &mut work)?;
            Ok(bucket.bytes(key))
        })? {
            return Ok(());
        }
        let mut bucket = Bucket::default();
        state.reserve(bucket.bytes(key))?;
        bucket.restore(row, state, &mut work)?;
        let bytes = bucket.bytes(key);
        self.buckets
            .build_insert(key.clone(), bucket, bytes, &mut work)
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        (std::mem::size_of::<Self>() as u64).saturating_add(self.buckets.entries_bytes())
    }

    pub(crate) fn check_bucket_limit(&self, budget: &mut WorkBudget) -> Result<()> {
        budget.charge(self.buckets.len() as u64)?;
        for (_, bucket) in self.buckets.iter() {
            check_bucket_weight(bucket.weight, budget.limits.max_join_bucket)?;
        }
        Ok(())
    }
    pub fn new(key_column: usize, width: usize) -> Result<Self> {
        if key_column >= width {
            return Err(Error::new("INVALID_PLAN", "join key outside row schema"));
        }
        Ok(Self {
            key_column,
            width,
            buckets: PagedMap::default(),
        })
    }
    fn key<'a>(&self, row: &'a Row) -> Result<&'a Value> {
        if row.len() != self.width {
            return Err(Error::new(
                "ROW_SHAPE",
                "join row width differs from bound schema",
            ));
        }
        Ok(&row[self.key_column])
    }

    pub fn apply(&self, delta: &Delta, budget: &mut WorkBudget) -> Result<Self> {
        let by_key = index_delta(self, delta, budget)?;
        let building = self.buckets.is_empty()
            || (self.buckets.len() == by_key.len() && self.buckets.keys().eq(by_key.keys()));
        let mut next = self.clone();
        if building {
            next.buckets = PagedMap::default();
        } else {
            next.buckets
                .reserve_edits(by_key.len(), by_key.len(), budget)?;
        }
        for (key, change) in by_key {
            let empty = Bucket::default();
            let old = self.buckets.get(&key).unwrap_or(&empty);
            let (rows, _) = old.rows.apply_counted(&change, budget)?;
            let mut added: i128 = 0;
            let mut retained = old.weight;
            for (_, weight) in change.iter() {
                budget.charge(1)?;
                if *weight < 0 {
                    retained = retained.checked_add(*weight).ok_or_else(bucket_overflow)?;
                } else {
                    added = added.checked_add(*weight).ok_or_else(bucket_overflow)?;
                }
            }
            let weight = retained.checked_add(added).ok_or_else(bucket_overflow)?;
            check_bucket_weight(weight, budget.limits.max_join_bucket)?;
            if rows.rows().is_empty() {
                next.buckets.remove_reserved(&key, budget)?;
            } else {
                let bucket = Bucket { rows, weight };
                let bytes = bucket.bytes(&key);
                if building {
                    next.buckets.push_sorted(key, bucket, bytes, budget)?;
                } else {
                    next.buckets.insert_reserved(key, bucket, bytes, budget)?;
                }
            }
        }
        Ok(next)
    }
    pub fn bucket(&self, key: &Value) -> Option<&Relation> {
        self.buckets.get(key).map(|bucket| &bucket.rows)
    }
}

fn index_delta(
    arrangement: &Arrangement,
    delta: &Delta,
    budget: &mut WorkBudget,
) -> Result<BTreeMap<Value, Delta>> {
    if delta.len() > budget.limits.max_delta_rows {
        return Err(Error::new("DELTA_LIMIT", "input delta exceeds row budget"));
    }
    let mut result: BTreeMap<Value, Delta> = BTreeMap::new();
    for (row, weight) in delta.iter() {
        budget.charge(1)?;
        let key = arrangement.key(row)?;
        if !key.is_null() {
            budget.reserve_bytes(crate::memory::value(key).saturating_add(80))?;
            budget.emit_clone(result.entry(key.clone()).or_default(), row, *weight)?;
        }
    }
    Ok(result)
}

fn pair(
    left: &Row,
    right: &Row,
    lw: i128,
    rw: i128,
    output: &mut Delta,
    budget: &mut WorkBudget,
) -> Result<()> {
    let product = lw
        .checked_mul(rw)
        .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "join multiplicity product overflow"))?;
    budget.charge(1)?;
    budget.reserve_bytes(80)?;
    let row = joined_row(left, right, budget)?;
    budget.emit_charged(output, row, product)
}

pub(crate) fn joined_row(left: &Row, right: &Row, budget: &mut WorkBudget) -> Result<Row> {
    let bytes = left
        .iter()
        .chain(right)
        .map(crate::memory::value)
        .fold(std::mem::size_of::<Row>() as u64, u64::saturating_add);
    budget.reserve_bytes(bytes)?;
    Ok(left.iter().chain(right).cloned().collect())
}

pub fn join_delta(
    left: &Arrangement,
    right: &Arrangement,
    d_left: &Delta,
    d_right: &Delta,
    join: &Join,
    budget: &mut WorkBudget,
) -> Result<Delta> {
    join_delta_observed(left, right, d_left, d_right, join, budget, None)
}

pub(crate) struct JoinProbe<'a> {
    pub(crate) arrangement: &'static str,
    pub(crate) key: &'a Value,
    pub(crate) matched_distinct_rows: usize,
}

pub(crate) fn join_delta_observed(
    left: &Arrangement,
    right: &Arrangement,
    d_left: &Delta,
    d_right: &Delta,
    join: &Join,
    budget: &mut WorkBudget,
    mut observed: Option<&mut dyn FnMut(JoinProbe<'_>)>,
) -> Result<Delta> {
    if join.kind != crate::sql::JoinKind::Inner
        || join.left != left.key_column
        || left.width.checked_add(right.key_column) != Some(join.right)
    {
        return Err(Error::new(
            "INVALID_PLAN",
            "join keys and arrangements differ",
        ));
    }
    if d_left.len() > budget.limits.max_delta_rows {
        return Err(Error::new("DELTA_LIMIT", "input delta exceeds row budget"));
    }
    let d_right_index = index_delta(right, d_right, budget)?;
    let mut output = Delta::default();
    // dL join R, probing only the immutable old right index.
    for (l, lw) in d_left.iter() {
        budget.charge(1)?;
        let key = left.key(l)?;
        if key.is_null() {
            continue;
        }
        let old_right = right.bucket(key);
        if let Some(capture) = observed.as_mut() {
            capture(JoinProbe {
                arrangement: "old_right",
                key,
                matched_distinct_rows: old_right.map_or(0, |bucket| bucket.rows().len()),
            });
        }
        if let Some(bucket) = old_right {
            for (r, rw) in bucket.rows() {
                pair(l, r, *lw, *rw, &mut output, budget)?;
            }
        }
        // dL join dR, with signed weights in the small delta index.
        let delta_right = d_right_index.get(key);
        if let Some(capture) = observed.as_mut() {
            capture(JoinProbe {
                arrangement: "delta_right",
                key,
                matched_distinct_rows: delta_right.map_or(0, Delta::len),
            });
        }
        if let Some(bucket) = delta_right {
            for (r, rw) in bucket.iter() {
                pair(l, r, *lw, *rw, &mut output, budget)?;
            }
        }
    }
    // L join dR, probing only the immutable old left index.
    for (r, rw) in d_right.iter() {
        budget.charge(1)?;
        let key = right.key(r)?;
        if key.is_null() {
            continue;
        }
        let old_left = left.bucket(key);
        if let Some(capture) = observed.as_mut() {
            capture(JoinProbe {
                arrangement: "old_left",
                key,
                matched_distinct_rows: old_left.map_or(0, |bucket| bucket.rows().len()),
            });
        }
        if let Some(bucket) = old_left {
            for (l, lw) in bucket.rows() {
                pair(l, r, *lw, *rw, &mut output, budget)?;
            }
        }
    }
    Ok(output)
}

pub(crate) fn null_row(columns: &[Column], budget: &mut WorkBudget) -> Result<Row> {
    budget.reserve_bytes(
        (std::mem::size_of::<Row>() + std::mem::size_of::<Value>() * columns.len()) as u64,
    )?;
    Ok(columns
        .iter()
        .map(|column| Value::typed_null(column.data_type))
        .collect())
}

pub(crate) fn left_join_delta(
    old: (&Arrangement, &Arrangement),
    next: (&Arrangement, &Arrangement),
    changes: (&Delta, &Delta),
    right_columns: &[Column],
    budget: &mut WorkBudget,
    mut observed: Option<&mut dyn FnMut(JoinProbe<'_>)>,
) -> Result<Delta> {
    let nulls = null_row(right_columns, budget)?;
    let mut affected = BTreeSet::new();
    let mut output = Delta::default();
    for (left, arrangement, delta) in [(true, old.0, changes.0), (false, old.1, changes.1)] {
        for (row, weight) in delta.iter() {
            budget.charge(1)?;
            let key = arrangement.key(row)?;
            if key.is_null() {
                if left {
                    pair(row, &nulls, *weight, 1, &mut output, budget)?;
                }
            } else if !affected.contains(key) {
                budget.reserve_bytes(64)?;
                affected.insert(key);
            }
        }
    }
    for key in affected {
        budget.charge(1)?;
        let old_right = old.1.bucket(key);
        if let Some(capture) = observed.as_mut() {
            capture(JoinProbe {
                arrangement: "old_right",
                key,
                matched_distinct_rows: old_right.map_or(0, |bucket| bucket.rows().len()),
            });
        }
        for ((left, right), sign) in [
            ((old.0.bucket(key), old_right), -1),
            ((next.0.bucket(key), next.1.bucket(key)), 1),
        ] {
            let Some(left) = left else {
                continue;
            };
            for (row, weight) in left.rows() {
                if let Some(right) = right {
                    for (matched, right_weight) in right.rows() {
                        pair(
                            row,
                            matched,
                            *weight * sign,
                            *right_weight,
                            &mut output,
                            budget,
                        )?;
                    }
                } else {
                    pair(row, &nulls, *weight * sign, 1, &mut output, budget)?;
                }
            }
        }
    }
    Ok(output)
}

#[cfg(test)]
mod left_join_tests {
    use super::*;
    use crate::{DataType, Identifier, limits::Limits};

    #[test]
    fn exhausted_pair_work_is_refused_before_reserving_row_memory() {
        let row = vec![Value::Text(Some("a value that would need a copy".into()))];
        let mut output = Delta::default();
        let mut budget = WorkBudget::new(&Limits {
            max_work: 0,
            max_staged_bytes: 0,
            ..Limits::default()
        });
        let error = pair(&row, &row, 1, 1, &mut output, &mut budget).unwrap_err();
        assert_eq!(error.code, "WORK_LIMIT");
        assert_eq!(budget.staged_bytes(), 0);
        assert!(output.is_empty());
    }

    #[test]
    fn charges_first_match_fan_out_and_refuses_an_insufficient_budget() {
        let limits = Limits::default();
        let key = Value::Int64(Some(7));
        let integer = |value| Value::Int64(Some(value));
        let right_columns = [
            Column {
                name: Identifier::new("key", false).unwrap(),
                data_type: DataType::Int64,
                nullable: false,
            },
            Column {
                name: Identifier::new("id", false).unwrap(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let mut facts = Delta::default();
        for id in 0..32 {
            facts.add(vec![key.clone(), integer(id)], 1).unwrap();
        }
        let left = Arrangement::new(0, 2)
            .unwrap()
            .apply(&facts, &mut WorkBudget::new(&limits))
            .unwrap();
        let empty_right = Arrangement::new(0, 2).unwrap();
        let empty = Delta::default();
        let mut observations = Vec::new();
        for matches in [1, 8, 32] {
            let mut dimensions = Delta::default();
            for id in 0..matches {
                dimensions.add(vec![key.clone(), integer(id)], 1).unwrap();
            }
            let right = empty_right
                .apply(&dimensions, &mut WorkBudget::new(&limits))
                .unwrap();
            let mut budget = WorkBudget::new(&limits);
            let evaluate = |budget: &mut WorkBudget| {
                left_join_delta(
                    (&left, &empty_right),
                    (&left, &right),
                    (&empty, &dimensions),
                    &right_columns,
                    budget,
                    None,
                )
            };
            let delta = evaluate(&mut budget).unwrap();
            let retractions = delta
                .iter()
                .filter(|(row, weight)| row[2..].iter().all(Value::is_null) && **weight == -1)
                .count();
            assert_eq!(retractions, 32);
            assert_eq!(delta.len(), 32 * (matches as usize + 1));
            let units = budget.used();
            assert_eq!(units, matches as u64 + 1 + 32 + 32 * matches as u64);
            let mut limited = WorkBudget::new(&Limits {
                max_work: units - 1,
                ..limits.clone()
            });
            assert_eq!(evaluate(&mut limited).unwrap_err().code, "WORK_LIMIT");
            assert!(empty_right.bucket(&key).is_none());
            observations.push((matches, units));
        }
        eprintln!(
            "left join fan-out with 32 facts by right rows and charged work: {observations:?}"
        );
    }
}
