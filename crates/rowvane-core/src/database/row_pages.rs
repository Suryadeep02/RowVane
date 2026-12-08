use crate::{Result, Row, Value, memory, operators::WorkBudget};
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::Arc,
};

const PAGE_ROWS: usize = 64;
const LOW_WATER: usize = PAGE_ROWS / 4;
const PAGE_ENTRY_BYTES: u64 = 128;

#[derive(Clone, Debug, Default)]
struct Page {
    rows: BTreeMap<Arc<Value>, Arc<Row>>,
    bytes: u64,
}

impl Page {
    fn from_rows(rows: BTreeMap<Arc<Value>, Arc<Row>>) -> Self {
        let bytes = rows
            .iter()
            .map(|(key, row)| row_bytes(key, row))
            .fold(0, u64::saturating_add);
        Self { rows, bytes }
    }

    fn insert(&mut self, key: Value, row: Row) {
        if let Some((stored_key, old_row)) = self.rows.get_key_value(&key) {
            self.bytes -= row_bytes(stored_key, old_row);
            self.bytes += row_bytes(stored_key, &row);
        } else {
            self.bytes += row_bytes(&key, &row);
        }
        self.rows.insert(Arc::new(key), Arc::new(row));
    }
}

/// A read-only, primary-key-ordered view of the rows at one database cut.
#[derive(Clone, Debug, Default)]
pub struct TableRows {
    pages: Arc<BTreeMap<Arc<Value>, Arc<Page>>>,
    len: usize,
    bytes: u64,
}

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

fn directory_bound(len: usize) -> u64 {
    leaf_bound(len).saturating_mul(PAGE_ENTRY_BYTES)
}

fn leaf_bound(len: usize) -> u64 {
    // Adjacent pairs retain at least LOW_WATER + 1 rows between them.
    // Charge the bound so a checkpoint may restore a different packing.
    2 * (len / (LOW_WATER + 1)) as u64 + u64::from(len != 0)
}

impl TableRows {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn get(&self, key: &Value) -> Option<&Row> {
        self.page_for(key)
            .and_then(|(_, page)| page.rows.get(key))
            .map(Arc::as_ref)
    }
    pub fn contains_key(&self, key: &Value) -> bool {
        self.get(key).is_some()
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Value, &Row)> {
        self.pages.values().flat_map(|page| {
            page.rows
                .iter()
                .map(|(key, row)| (key.as_ref(), row.as_ref()))
        })
    }
    pub fn values(&self) -> impl DoubleEndedIterator<Item = &Row> {
        self.iter().map(|(_, row)| row)
    }
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &Value> {
        self.iter().map(|(key, _)| key)
    }

    pub(super) fn estimated_bytes(&self) -> u64 {
        self.bytes.saturating_add(directory_bound(self.len))
    }

    fn page_for(&self, key: &Value) -> Option<(&Arc<Value>, &Arc<Page>)> {
        self.pages
            .range::<Value, _>((Unbounded, Included(key)))
            .next_back()
            .or_else(|| self.pages.first_key_value())
    }

    pub(super) fn additional_insert_bytes(&self, key: &Value, row: &Row) -> u64 {
        row_bytes(key, row)
            .saturating_add(directory_bound(self.len + 1) - directory_bound(self.len))
    }

    pub(super) fn insert(
        &mut self,
        key: Value,
        row: Row,
        budget: &mut WorkBudget,
    ) -> Result<usize> {
        self.reserve_edit(budget)?;
        self.insert_row(key, row, budget, false)
    }

    // A checkpoint or schema rebuild owns its new pages outright.
    pub(super) fn build_insert(
        &mut self,
        key: Value,
        row: Row,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        self.insert_row(key, row, budget, true).map(|_| ())
    }

    fn insert_row(
        &mut self,
        key: Value,
        row: Row,
        budget: &mut WorkBudget,
        rebuilding: bool,
    ) -> Result<usize> {
        let target = self.page_for(&key);
        let creates_row = target.is_none_or(|(_, page)| !page.rows.contains_key(&key));
        let splits = creates_row && target.is_some_and(|(_, page)| page.rows.len() == PAGE_ROWS);
        let copied = self.reserve_copy(target.iter().map(|(_, page)| *page), budget)?;
        if rebuilding {
            budget.reserve_bytes(128)?;
            if splits || copied != 0 {
                budget.reserve_bytes(PAGE_ROWS as u64 * 64 + PAGE_ENTRY_BYTES)?;
            } else if target.is_none() {
                budget.reserve_bytes(PAGE_ENTRY_BYTES)?;
            }
        }
        if splits {
            budget.charge(PAGE_ROWS as u64)?;
        }
        let old_fence = target.map(|(fence, _)| Arc::clone(fence));
        let pages = Arc::make_mut(&mut self.pages);
        let mut page = old_fence
            .and_then(|fence| pages.remove(&fence))
            .unwrap_or_default();
        self.bytes -= page.bytes;
        let writable = Arc::make_mut(&mut page);
        writable.insert(key, row);
        if splits {
            let right = writable
                .rows
                .keys()
                .nth(PAGE_ROWS / 2)
                .expect("full page")
                .clone();
            let new_page = Page::from_rows(writable.rows.split_off(&right));
            writable.bytes -= new_page.bytes;
            self.bytes += new_page.bytes;
            pages.insert(right, Arc::new(new_page));
        }
        let fence = writable
            .rows
            .first_key_value()
            .expect("nonempty page")
            .0
            .clone();
        self.bytes += page.bytes;
        pages.insert(fence, page);
        self.len += usize::from(creates_row);
        Ok(copied)
    }

    pub(super) fn remove(
        &mut self,
        key: &Value,
        budget: &mut WorkBudget,
    ) -> Result<(Option<Arc<Row>>, usize)> {
        if !self.contains_key(key) {
            return Ok((None, 0));
        }
        self.reserve_edit(budget)?;
        self.remove_reserved(key, budget)
    }

    pub(super) fn reserve_deletions(&self, count: usize, budget: &mut WorkBudget) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        // Each original leaf can be copied at most once. Deletion can merge
        // two leaves and reuse the same transient workspace on the next key.
        let copies = (count as u64).saturating_mul(2).min(leaf_bound(self.len));
        budget.reserve_bytes(copies.saturating_mul(PAGE_ROWS as u64 * 64 + PAGE_ENTRY_BYTES))?;
        self.reserve_edit(budget)
    }

    pub(super) fn remove_reserved(
        &mut self,
        key: &Value,
        budget: &mut WorkBudget,
    ) -> Result<(Option<Arc<Row>>, usize)> {
        let Some((fence, page)) = self.page_for(key) else {
            return Ok((None, 0));
        };
        if !page.rows.contains_key(key) {
            return Ok((None, 0));
        }
        let neighbor = (page.rows.len() > 1 && page.rows.len() <= LOW_WATER)
            .then(|| {
                self.pages
                    .range::<Arc<Value>, _>((Excluded(fence), Unbounded))
                    .next()
                    .filter(|(_, other)| other.rows.len() + page.rows.len() <= PAGE_ROWS)
                    .or_else(|| {
                        self.pages
                            .range::<Arc<Value>, _>(..fence)
                            .next_back()
                            .filter(|(_, other)| other.rows.len() + page.rows.len() <= PAGE_ROWS)
                    })
            })
            .flatten();
        let copied = self.reserve_copy(
            std::iter::once(page).chain(neighbor.iter().map(|(_, page)| *page)),
            budget,
        )?;
        if let Some((_, neighbor)) = neighbor {
            budget.charge((neighbor.rows.len() + page.rows.len()) as u64)?;
        }
        let fence = fence.clone();
        let neighbor = neighbor.map(|(key, _)| key.clone());
        let pages = Arc::make_mut(&mut self.pages);
        let mut page = pages.remove(&fence).expect("indexed page");
        self.bytes -= page.bytes;
        let writable = Arc::make_mut(&mut page);
        let (stored_key, removed) = writable.rows.remove_entry(key).expect("located row");
        writable.bytes -= row_bytes(&stored_key, &removed);
        if let Some(other) = neighbor {
            let mut neighbor = pages.remove(&other).expect("adjacent page");
            self.bytes -= neighbor.bytes;
            let neighbor = Arc::make_mut(&mut neighbor);
            writable.rows.append(&mut neighbor.rows);
            writable.bytes += neighbor.bytes;
        }
        if let Some((fence, _)) = page.rows.first_key_value() {
            self.bytes += page.bytes;
            pages.insert(fence.clone(), page);
        }
        self.len -= 1;
        Ok((Some(removed), copied))
    }

    fn reserve_edit(&self, budget: &mut WorkBudget) -> Result<()> {
        // Split/merge can move up to one page of shared entries after
        // cloning them. The per-edit bound is independent of page layout
        // and excludes unchanged key and row payloads.
        let entries = (self.len + 1).min(PAGE_ROWS + 1) as u64;
        budget.reserve_bytes(entries * 128 + 3 * PAGE_ENTRY_BYTES)
    }

    fn reserve_copy<'a>(
        &self,
        pages: impl Iterator<Item = &'a Arc<Page>>,
        budget: &mut WorkBudget,
    ) -> Result<usize> {
        let shared_directory = Arc::strong_count(&self.pages) > 1;
        budget.charge(1)?;
        if shared_directory {
            budget.charge(self.pages.len() as u64)?;
            budget.reserve_bytes(directory_bound(self.len))?;
        }
        let mut copied = 0;
        for page in pages {
            if shared_directory || Arc::strong_count(page) > 1 {
                budget.charge(page.rows.len() as u64)?;
                copied += page.rows.len();
            }
        }
        Ok(copied)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::Limits;

    fn number(value: i64) -> Value {
        Value::Int64(Some(value))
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
        assert_eq!(table.pages.len(), 1);
        let last = table.keys().next_back().unwrap();
        assert_eq!(*last, number(i64::MAX));
    }

    #[test]
    fn rejected_split_does_not_change_a_pinned_cut_or_the_candidate() {
        let mut table = TableRows::default();
        let limits = Limits::default();
        for id in 0..PAGE_ROWS as i64 {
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
        assert!(Arc::ptr_eq(&table.pages, &pinned.pages));
        assert_eq!(table.estimated_bytes(), pinned.estimated_bytes());
    }
}
