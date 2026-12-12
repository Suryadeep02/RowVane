use crate::{Error, Result, operators::WorkBudget};
use std::{
    collections::{BTreeMap, btree_map},
    ops::Bound::{self, Excluded, Included, Unbounded},
    sync::Arc,
};

const PAGE_ROWS: usize = 64;
const LOW_WATER: usize = PAGE_ROWS / 4;
const PAGE_ENTRY_BYTES: u64 = 128;

type PageEntries<K, V> = BTreeMap<Arc<K>, (Arc<V>, u64)>;
type Directory<K, V> = BTreeMap<Arc<K>, Arc<Page<K, V>>>;
type LeafIter<'a, K, V> = btree_map::Iter<'a, Arc<K>, (Arc<V>, u64)>;
type PageRef<'a, K, V> = (&'a Arc<K>, &'a Arc<Page<K, V>>);

#[derive(Debug)]
struct Page<K, V> {
    rows: PageEntries<K, V>,
    bytes: u64,
}

impl<K, V> Default for Page<K, V> {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            bytes: 0,
        }
    }
}

impl<K, V> Clone for Page<K, V> {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            bytes: self.bytes,
        }
    }
}

impl<K: Ord, V> Page<K, V> {
    fn from_rows(rows: PageEntries<K, V>) -> Self {
        let bytes = rows
            .values()
            .map(|(_, bytes)| *bytes)
            .fold(0, u64::saturating_add);
        Self { rows, bytes }
    }

    fn insert(&mut self, key: K, value: V, bytes: u64) {
        let previous = self.rows.insert(Arc::new(key), (Arc::new(value), bytes));
        self.bytes = (self.bytes - previous.map_or(0, |(_, bytes)| bytes)).saturating_add(bytes);
    }
}

#[derive(Debug)]
struct Root<K, V, M> {
    entries: Directory<K, V>,
    metadata: M,
}

impl<K, V, M: Clone> Clone for Root<K, V, M> {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            metadata: self.metadata.clone(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct PagedMap<K, V, M = ()> {
    pages: Arc<Root<K, V, M>>,
    len: usize,
    bytes: u64,
}

impl<K, V, M> Clone for PagedMap<K, V, M> {
    fn clone(&self) -> Self {
        Self {
            pages: self.pages.clone(),
            len: self.len,
            bytes: self.bytes,
        }
    }
}

impl<K, V, M: Default> Default for PagedMap<K, V, M> {
    fn default() -> Self {
        Self {
            pages: Arc::new(Root {
                entries: BTreeMap::new(),
                metadata: M::default(),
            }),
            len: 0,
            bytes: 0,
        }
    }
}

impl<K: Ord, V: PartialEq, M: Clone + Default> PartialEq for PagedMap<K, V, M> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}

impl<K: Ord, V: Eq, M: Clone + Default> Eq for PagedMap<K, V, M> {}

pub(crate) struct PageIter<'a, K, V> {
    pages: btree_map::Values<'a, Arc<K>, Arc<Page<K, V>>>,
    entries: Option<LeafIter<'a, K, V>>,
    remaining: usize,
}

impl<'a, K, V> Iterator for PageIter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some((key, (value, _))) = self.entries.as_mut().and_then(Iterator::next) {
                self.remaining -= 1;
                return Some((key, value));
            }
            self.entries = Some(self.pages.next()?.rows.iter());
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<K, V> ExactSizeIterator for PageIter<'_, K, V> {}

fn directory_bound(len: usize) -> u64 {
    leaf_bound(len).saturating_mul(PAGE_ENTRY_BYTES)
}

fn leaf_bound(len: usize) -> u64 {
    // Adjacent pairs retain at least LOW_WATER + 1 rows between them.
    // Charge the bound so a checkpoint may restore a different packing.
    2 * (len / (LOW_WATER + 1)) as u64 + u64::from(len != 0)
}

impl<K: Ord, V, M: Clone + Default> PagedMap<K, V, M> {
    pub(crate) fn metadata(&self) -> &M {
        &self.pages.metadata
    }

    pub(crate) fn metadata_mut(&mut self) -> &mut M {
        // A row edit has already staged the writable directory and paid for any copy.
        &mut Arc::get_mut(&mut self.pages)
            .expect("staged page directory")
            .metadata
    }

    #[cfg(test)]
    pub(crate) fn page_count(&self) -> usize {
        self.pages.entries.len()
    }

    #[cfg(test)]
    pub(crate) fn shares_directory_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pages, &other.pages)
    }

    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn get(&self, key: &K) -> Option<&V> {
        self.page_for(key)
            .and_then(|(_, page)| page.rows.get(key))
            .map(|(value, _)| value.as_ref())
    }
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.pages.entries.values().flat_map(|page| {
            page.rows
                .iter()
                .map(|(key, (value, _))| (key.as_ref(), value.as_ref()))
        })
    }
    pub(crate) fn entries_from(&self, offset: usize) -> PageIter<'_, K, V> {
        let remaining = self.len.saturating_sub(offset);
        let mut offset = offset;
        let mut pages = self.pages.entries.values();
        let entries = loop {
            let Some(page) = pages.next() else { break None };
            if offset < page.rows.len() {
                let mut entries = page.rows.iter();
                if offset > 0 {
                    entries.nth(offset - 1);
                }
                break Some(entries);
            }
            offset -= page.rows.len();
        };
        PageIter {
            pages,
            entries,
            remaining,
        }
    }

    pub(crate) fn range<'a>(
        &'a self,
        from: &'a K,
        until: Option<&'a K>,
    ) -> impl Iterator<Item = (&'a K, &'a V)> + 'a {
        self.range_entries(Included(from), until.map_or(Unbounded, Excluded))
            .map(|(key, row, _)| (key, row.as_ref()))
    }

    pub(crate) fn range_entries<'a>(
        &'a self,
        from: Bound<&'a K>,
        through: Bound<&'a K>,
    ) -> impl Iterator<Item = (&'a K, &'a Arc<V>, u64)> + 'a {
        let first = match from {
            Included(key) | Excluded(key) => self
                .page_for(key)
                .map_or(Unbounded, |(key, _)| Included(key.as_ref())),
            Unbounded => Unbounded,
        };
        let upper_allows = move |key: &K| match through {
            Included(through) => key <= through,
            Excluded(until) => key < until,
            Unbounded => true,
        };
        self.pages
            .entries
            .range::<K, _>((first, Unbounded))
            .take_while(move |(fence, _)| upper_allows(fence.as_ref()))
            .flat_map(move |(_, page)| {
                page.rows
                    .range::<K, _>((from, Unbounded))
                    .map(|(key, (value, bytes))| (key.as_ref(), value, *bytes))
            })
            .take_while(move |(key, _, _)| upper_allows(key))
    }

    pub fn values(&self) -> impl DoubleEndedIterator<Item = &V> {
        self.iter().map(|(_, row)| row)
    }
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.entries_bytes()
            .saturating_add(directory_bound(self.len))
    }

    pub(crate) fn entries_bytes(&self) -> u64 {
        self.bytes
    }

    fn page_for(&self, key: &K) -> Option<PageRef<'_, K, V>> {
        self.pages
            .entries
            .range::<K, _>((Unbounded, Included(key)))
            .next_back()
            .or_else(|| self.pages.entries.first_key_value())
    }

    pub(crate) fn additional_insert_bytes(&self, entry_bytes: u64) -> u64 {
        entry_bytes.saturating_add(directory_bound(self.len + 1) - directory_bound(self.len))
    }

    pub(crate) fn insert(
        &mut self,
        key: K,
        value: V,
        entry_bytes: u64,
        budget: &mut WorkBudget,
    ) -> Result<usize> {
        self.reserve_edit(budget)?;
        self.insert_reserved(key, value, entry_bytes, budget)
    }

    pub(crate) fn insert_reserved(
        &mut self,
        key: K,
        value: V,
        entry_bytes: u64,
        budget: &mut WorkBudget,
    ) -> Result<usize> {
        self.insert_row(key, value, entry_bytes, budget, false)
    }

    // A checkpoint or schema rebuild owns its new pages outright.
    pub(crate) fn build_insert(
        &mut self,
        key: K,
        value: V,
        entry_bytes: u64,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        self.insert_row(key, value, entry_bytes, budget, true)
            .map(|_| ())
    }

    // A new sorted bag can append to its last leaf without a copy or split.
    // The caller reserves each new entry's storage before pushing it.
    pub(crate) fn push_sorted(
        &mut self,
        key: K,
        value: V,
        entry_bytes: u64,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        budget.charge(1)?;
        let pages = &mut Arc::get_mut(&mut self.pages)
            .expect("new ordered pages")
            .entries;
        if let Some(mut entry) = pages.last_entry()
            && entry.get().rows.len() < PAGE_ROWS
        {
            let page = Arc::get_mut(entry.get_mut()).expect("new leaf");
            debug_assert!(
                page.rows
                    .last_key_value()
                    .is_some_and(|(last, _)| **last < key)
            );
            page.insert(key, value, entry_bytes);
        } else {
            let mut page = Page::default();
            page.insert(key, value, entry_bytes);
            let fence = page
                .rows
                .first_key_value()
                .expect("nonempty page")
                .0
                .clone();
            pages.insert(fence, Arc::new(page));
        }
        self.bytes = self.bytes.saturating_add(entry_bytes);
        self.len += 1;
        Ok(())
    }

    fn insert_row(
        &mut self,
        key: K,
        value: V,
        entry_bytes: u64,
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
        let pages = &mut Arc::make_mut(&mut self.pages).entries;
        let mut page = old_fence
            .and_then(|fence| pages.remove(&fence))
            .unwrap_or_default();
        self.bytes -= page.bytes;
        let writable = Arc::make_mut(&mut page);
        writable.insert(key, value, entry_bytes);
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

    pub(crate) fn update_build(
        &mut self,
        key: &K,
        update: impl FnOnce(&mut V) -> Result<u64>,
    ) -> Result<bool> {
        let Some((fence, _)) = self.page_for(key) else {
            return Ok(false);
        };
        let fence = Arc::clone(fence);
        let unique = || Error::new("INVARIANT_VIOLATION", "rebuild must own its new pages");
        let directory = &mut Arc::get_mut(&mut self.pages).ok_or_else(unique)?.entries;
        let outer = directory.get_mut(&fence).expect("indexed page");
        let page = Arc::get_mut(outer).ok_or_else(unique)?;
        let Some((value, entry_bytes)) = page.rows.get_mut(key) else {
            return Ok(false);
        };
        let next_bytes = update(Arc::get_mut(value).ok_or_else(unique)?)?;
        self.bytes = (self.bytes - *entry_bytes).saturating_add(next_bytes);
        page.bytes = (page.bytes - *entry_bytes).saturating_add(next_bytes);
        *entry_bytes = next_bytes;
        Ok(true)
    }

    pub(crate) fn remove(
        &mut self,
        key: &K,
        budget: &mut WorkBudget,
    ) -> Result<(Option<Arc<V>>, usize)> {
        if !self.contains_key(key) {
            return Ok((None, 0));
        }
        self.reserve_edit(budget)?;
        self.remove_reserved(key, budget)
    }

    pub(crate) fn reserve_deletions(&self, count: usize, budget: &mut WorkBudget) -> Result<()> {
        self.reserve_edits(count, 0, budget)
    }

    pub(crate) fn reserve_edits(
        &self,
        count: usize,
        growth: usize,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let peak_rows = self.len.saturating_add(growth);
        // Two existing neighbors would require more than LOW_WATER
        // entries. This map has at most one leaf under any packing, and
        // the edit fits that leaf without split or merge workspace.
        if self.len <= LOW_WATER && peak_rows <= PAGE_ROWS {
            return budget.reserve_bytes(peak_rows as u64 * 64 + PAGE_ENTRY_BYTES);
        }
        // The evolving candidate owns at most this many new leaves.
        let pages = (count as u64).saturating_mul(2).min(leaf_bound(peak_rows));
        let slots = (peak_rows as u64).min(pages.saturating_mul(PAGE_ROWS as u64));
        budget.reserve_bytes(
            slots
                .saturating_mul(64)
                .saturating_add(pages.saturating_mul(PAGE_ENTRY_BYTES)),
        )?;
        reserve_leaf_edit(peak_rows, budget)
    }

    pub(crate) fn remove_reserved(
        &mut self,
        key: &K,
        budget: &mut WorkBudget,
    ) -> Result<(Option<Arc<V>>, usize)> {
        let Some((fence, page)) = self.page_for(key) else {
            return Ok((None, 0));
        };
        if !page.rows.contains_key(key) {
            return Ok((None, 0));
        }
        let neighbor = (page.rows.len() > 1 && page.rows.len() <= LOW_WATER)
            .then(|| {
                self.pages
                    .entries
                    .range::<Arc<K>, _>((Excluded(fence), Unbounded))
                    .next()
                    .filter(|(_, other)| other.rows.len() + page.rows.len() <= PAGE_ROWS)
                    .or_else(|| {
                        self.pages
                            .entries
                            .range::<Arc<K>, _>(..fence)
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
        let pages = &mut Arc::make_mut(&mut self.pages).entries;
        let mut page = pages.remove(&fence).expect("indexed page");
        self.bytes -= page.bytes;
        let writable = Arc::make_mut(&mut page);
        let (removed, bytes) = writable.rows.remove(key).expect("located row");
        writable.bytes -= bytes;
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

    pub(crate) fn remove_prefix(&mut self, count: usize, budget: &mut WorkBudget) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        if count == self.len {
            *self = Self::default();
            return Ok(());
        }

        let mut remaining = count;
        let mut whole = 0;
        let mut pages = self.pages.entries.values();
        let partial = loop {
            let page = pages.next().expect("prefix within map");
            if remaining < page.rows.len() {
                break Some(page);
            }
            remaining -= page.rows.len();
            whole += 1;
            if remaining == 0 {
                break None;
            }
        };
        let neighbor = partial.and_then(|left| {
            pages
                .next()
                .filter(|right| left.rows.len() - remaining + right.rows.len() <= LOW_WATER)
        });

        self.reserve_copy(std::iter::empty(), budget)?;
        budget.charge(whole as u64)?;
        // Reserve for a retained leaf independently of the current packing.
        // Fully removed leaves and their values are discarded by reference.
        let retained_limit = (self.len - count).min(PAGE_ROWS) as u64;
        budget.reserve_bytes(retained_limit * 64 + PAGE_ENTRY_BYTES)?;
        let replacement = if let Some(partial) = partial {
            let right = neighbor.into_iter().flat_map(|page| page.rows.iter());
            let entries = partial.rows.iter().skip(remaining).chain(right);
            budget.charge(
                (partial.rows.len() - remaining + neighbor.map_or(0, |page| page.rows.len()))
                    as u64,
            )?;
            Some(Page::from_rows(
                entries
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            ))
        } else {
            None
        };
        let dropping = whole + usize::from(partial.is_some()) + usize::from(neighbor.is_some());
        let pages = &mut Arc::make_mut(&mut self.pages).entries;
        for _ in 0..dropping {
            let (_, page) = pages.pop_first().expect("expired prefix leaf");
            self.bytes -= page.bytes;
        }
        if let Some(page) = replacement {
            let fence = page
                .rows
                .first_key_value()
                .expect("nonempty remainder")
                .0
                .clone();
            self.bytes += page.bytes;
            pages.insert(fence, Arc::new(page));
        }
        self.len -= count;
        Ok(())
    }

    fn reserve_edit(&self, budget: &mut WorkBudget) -> Result<()> {
        reserve_leaf_edit(self.len, budget)
    }

    fn reserve_copy<'a>(
        &self,
        pages: impl Iterator<Item = &'a Arc<Page<K, V>>>,
        budget: &mut WorkBudget,
    ) -> Result<usize>
    where
        K: 'a,
        V: 'a,
    {
        let shared_directory = Arc::strong_count(&self.pages) > 1;
        budget.charge(1)?;
        if shared_directory {
            budget.charge(self.pages.entries.len() as u64)?;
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

fn reserve_leaf_edit(rows: usize, budget: &mut WorkBudget) -> Result<()> {
    // Split/merge can move up to one page of shared entries after cloning.
    let entries = rows.saturating_add(1).min(PAGE_ROWS + 1) as u64;
    budget.reserve_bytes(entries * 128 + 3 * PAGE_ENTRY_BYTES)
}
