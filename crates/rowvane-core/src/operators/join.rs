use super::WorkBudget;
use crate::{
    Error, Result, Row, Value,
    bag::{Delta, Relation},
    sql::Join,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Arrangement {
    key_column: usize,
    width: usize,
    buckets: BTreeMap<Value, Relation>,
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
        let bucket = self.buckets.get(key);
        let extra = if bucket.is_none() {
            crate::memory::value(key)
                .saturating_add(std::mem::size_of::<Relation>() as u64)
                .saturating_add(64)
        } else {
            0
        };
        state.reserve(extra.saturating_add(
            if bucket.is_none_or(|r| !r.rows().contains_key(row)) {
                crate::memory::row(row).saturating_add(80)
            } else {
                0
            },
        ))?;
        self.buckets
            .entry(key.clone())
            .or_default()
            .restore_add(row.clone(), 1)
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.buckets
            .iter()
            .map(|(key, r)| {
                crate::memory::value(key)
                    .saturating_add(crate::memory::relation(r))
                    .saturating_add(64)
            })
            .fold(std::mem::size_of::<Self>() as u64, u64::saturating_add)
    }
    pub fn new(key_column: usize, width: usize) -> Result<Self> {
        if key_column >= width {
            return Err(Error::new("INVALID_PLAN", "join key outside row schema"));
        }
        Ok(Self {
            key_column,
            width,
            buckets: BTreeMap::new(),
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
    pub(crate) fn copy_work(&self) -> u64 {
        self.buckets
            .values()
            .map(|bucket| bucket.rows().len() as u64)
            .fold(0, u64::saturating_add)
    }

    pub fn apply(&self, delta: &Delta, budget: &mut WorkBudget) -> Result<Self> {
        let by_key = index_delta(self, delta, budget)?;
        budget.charge(self.copy_work())?;
        budget.reserve_bytes(self.estimated_bytes())?;
        let mut next = self.clone();
        for (key, change) in by_key {
            let empty = Relation::default();
            let old = self.buckets.get(&key).unwrap_or(&empty);
            budget.reserve_bytes(crate::memory::relation(old))?;
            budget.reserve_delta(&change)?;
            let new = old.apply(&change)?;
            let mut count = 0_i128;
            for weight in new.rows().values() {
                count = count
                    .checked_add(*weight)
                    .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "join bucket count overflow"))?;
            }
            if count > budget.limits.max_join_bucket as i128 {
                return Err(Error::new(
                    "JOIN_BUCKET_LIMIT",
                    "candidate join bucket exceeds limit",
                ));
            }
            if new.rows().is_empty() {
                next.buckets.remove(&key);
            } else {
                next.buckets.insert(key, new);
            }
        }
        Ok(next)
    }
    pub fn bucket(&self, key: &Value) -> Option<&Relation> {
        self.buckets.get(key)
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
    let bytes = left
        .iter()
        .chain(right)
        .map(crate::memory::value)
        .fold(std::mem::size_of::<Row>() as u64, u64::saturating_add);
    budget.reserve_bytes(bytes.saturating_add(80))?;
    let row = left.iter().chain(right).cloned().collect();
    budget.emit_reserved(output, row, product)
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
    if join.left != left.key_column || left.width.checked_add(right.key_column) != Some(join.right)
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
        let old_right = right.buckets.get(key);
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
        let old_left = left.buckets.get(key);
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
