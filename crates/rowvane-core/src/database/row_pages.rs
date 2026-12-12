use crate::{Error, Result, Row, Value, memory, operators::WorkBudget, paged_map::PagedMap};
use std::{
    ops::Bound::{Excluded, Included, Unbounded},
    sync::Arc,
};

/// A read-only, primary-key-ordered view of the rows at one database cut.
#[derive(Clone, Debug, Default)]
pub struct TableRows(PagedMap<Value, Row>);

impl std::ops::Index<&Value> for TableRows {
    type Output = Row;

    fn index(&self, key: &Value) -> &Row {
        self.get(key).expect("no entry found for key")
    }
}

fn row_bytes(key: &Value, row: &Row) -> u64 {
    memory::value(key)
        .saturating_add(memory::row(row))
        .saturating_add(64)
}

impl TableRows {
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn get(&self, key: &Value) -> Option<&Row> {
        self.0.get(key)
    }
    pub fn contains_key(&self, key: &Value) -> bool {
        self.0.contains_key(key)
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Value, &Row)> {
        self.0.iter()
    }
    pub fn values(&self) -> impl DoubleEndedIterator<Item = &Row> {
        self.0.values()
    }
    pub fn values_after<'a>(&'a self, key: &'a Value) -> impl Iterator<Item = &'a Row> + 'a {
        self.0
            .range(key, None)
            .skip_while(move |(candidate, _)| *candidate == key)
            .map(|(_, row)| row)
    }
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &Value> {
        self.0.keys()
    }
    /// Retain only rows within an exclusive lower and inclusive upper key.
    pub fn retain_range(
        &self,
        after: Option<&Value>,
        through: Option<&Value>,
        row_limit: usize,
        byte_limit: u64,
    ) -> Result<Vec<Arc<Row>>> {
        let mut rows = Vec::new();
        let mut remaining = byte_limit;
        for (_, row, bytes) in self.0.range_entries(
            after.map_or(Unbounded, Excluded),
            through.map_or(Unbounded, Included),
        ) {
            if rows.len() == row_limit {
                return Err(Error::new(
                    "TABLE_EXPORT_LIMIT",
                    "the selected range exceeds the row limit",
                ));
            }
            remaining = remaining.checked_sub(bytes).ok_or_else(|| {
                Error::new(
                    "TABLE_PIN_LIMIT",
                    "the selected range exceeds the retained byte limit",
                )
            })?;
            rows.push(Arc::clone(row));
        }
        Ok(rows)
    }
    /// Estimate the bytes charged when retaining this table's complete row root.
    pub fn estimated_bytes(&self) -> u64 {
        self.0.estimated_bytes()
    }
    pub(super) fn additional_insert_bytes(&self, key: &Value, row: &Row) -> u64 {
        self.0.additional_insert_bytes(row_bytes(key, row))
    }
    pub(super) fn insert(
        &mut self,
        key: Value,
        row: Row,
        budget: &mut WorkBudget,
    ) -> Result<usize> {
        let bytes = row_bytes(&key, &row);
        self.0.insert(key, row, bytes, budget)
    }
    pub(super) fn build_insert(
        &mut self,
        key: Value,
        row: Row,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        let bytes = row_bytes(&key, &row);
        self.0.build_insert(key, row, bytes, budget)
    }
    pub(super) fn remove(
        &mut self,
        key: &Value,
        budget: &mut WorkBudget,
    ) -> Result<(Option<Arc<Row>>, usize)> {
        self.0.remove(key, budget)
    }
    pub(super) fn reserve_deletions(&self, count: usize, budget: &mut WorkBudget) -> Result<()> {
        self.0.reserve_deletions(count, budget)
    }
    pub(super) fn remove_reserved(
        &mut self,
        key: &Value,
        budget: &mut WorkBudget,
    ) -> Result<(Option<Arc<Row>>, usize)> {
        self.0.remove_reserved(key, budget)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::Limits;
    use std::collections::BTreeMap;

    fn number(value: i64) -> Value {
        Value::Int64(Some(value))
    }

    #[test]
    fn a_bounded_range_shares_only_requested_rows_with_exact_key_bounds() {
        let limits = Limits::default();
        let mut table = TableRows::default();
        for id in 0..512 {
            let key = number(id);
            let row = vec![key.clone(), Value::Text(Some("x".repeat(20)))];
            table
                .insert(key, row, &mut WorkBudget::new(&limits))
                .unwrap();
        }
        let lower = number(254);
        let upper = number(257);
        let rows = table
            .retain_range(Some(&lower), Some(&upper), 3, 1024)
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
            [number(255), number(256), number(257)],
        );
        assert!(std::ptr::eq(
            rows[0].as_ref(),
            table.get(&number(255)).unwrap()
        ));
        assert!(
            table
                .retain_range(Some(&lower), Some(&lower), 3, 1024)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            table.retain_range(None, Some(&number(0)), 3, 1024).unwrap()[0][0],
            number(0)
        );
        assert_eq!(
            table
                .retain_range(Some(&number(510)), None, 3, 1024)
                .unwrap()[0][0],
            number(511)
        );
        assert_eq!(
            table
                .retain_range(Some(&lower), Some(&upper), 2, 1024)
                .unwrap_err()
                .code,
            "TABLE_EXPORT_LIMIT"
        );
        assert_eq!(
            table
                .retain_range(Some(&lower), Some(&upper), 3, 1)
                .unwrap_err()
                .code,
            "TABLE_PIN_LIMIT"
        );
        table
            .remove(&number(255), &mut WorkBudget::new(&limits))
            .unwrap();
        assert_eq!(rows[0][0], number(255));
    }

    #[test]
    fn descending_splits_and_deletes_preserve_every_row() {
        let limits = Limits::default();
        let mut table = TableRows::default();
        let mut reference = BTreeMap::new();
        for id in (0..=173).rev().chain([i64::MIN, i64::MAX]) {
            let key = number(id);
            let row = vec![key.clone(), Value::Text(Some("payload".repeat(6)))];
            table
                .insert(key.clone(), row.clone(), &mut WorkBudget::new(&limits))
                .unwrap();
            reference.insert(key, row);
            assert!(table.iter().eq(reference.iter()));
        }
        let pinned = table.clone();
        for index in (0..=172).step_by(2).chain((1..=173).step_by(2)) {
            let key = number(index);
            let (removed, _) = table.remove(&key, &mut WorkBudget::new(&limits)).unwrap();
            assert_eq!(removed.as_deref(), reference.remove(&key).as_ref());
            assert!(table.iter().eq(reference.iter()));
        }
        assert_eq!(pinned.len(), 176);
        assert_eq!(table.len(), 2);
        assert_eq!(table.0.page_count(), 1);
        let last = table.keys().next_back().unwrap();
        assert_eq!(*last, number(i64::MAX));
    }

    #[test]
    fn rejected_split_does_not_change_a_pinned_cut_or_the_candidate() {
        let mut table = TableRows::default();
        let limits = Limits::default();
        for id in 0..64 {
            let key = number(id);
            table
                .insert(
                    key.clone(),
                    vec![key, Value::Text(Some("long".repeat(224)))],
                    &mut WorkBudget::new(&limits),
                )
                .unwrap();
        }
        let pinned = table.clone();
        let limits = Limits {
            max_staged_bytes: 4_096,
            ..limits
        };
        let key = number(-1);
        let failure = table
            .insert(key.clone(), vec![key], &mut WorkBudget::new(&limits))
            .unwrap_err();
        assert_eq!(failure.code, "MEMORY_LIMIT");
        assert!(table.0.shares_directory_with(&pinned.0));
        assert_eq!(table.estimated_bytes(), pinned.estimated_bytes());
    }

    #[test]
    fn exclusive_seek_crosses_directory_fences_and_missing_keys() {
        let limits = Limits::default();
        let mut table = TableRows::default();
        for id in (0..4_096).rev().map(|id| id * 2) {
            let key = number(id);
            table
                .insert(
                    key.clone(),
                    vec![key, Value::Text(Some("payload".repeat(16)))],
                    &mut WorkBudget::new(&limits),
                )
                .unwrap();
        }
        assert!(table.0.page_count() > 32);
        for after in [
            -1,
            0,
            1,
            63,
            64,
            4_097,
            7_999,
            8_000,
            8_189,
            8_192,
            i64::MAX,
        ] {
            let key = number(after);
            assert!(
                table.values_after(&key).take(21).eq(table
                    .iter()
                    .filter(|(candidate, _)| *candidate > &key)
                    .map(|(_, row)| row)
                    .take(21)),
                "after {after}",
            );
        }
    }
}
