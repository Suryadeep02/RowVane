use crate::{
    Error, Result, Row, memory,
    operators::{RebuildBudget, WorkBudget},
    paged_map::{PageIter, PagedMap},
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Delta(BTreeMap<Row, i128>);
impl Delta {
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub(crate) fn contains(&self, row: &Row) -> bool {
        self.0.contains_key(row)
    }
    pub fn add(&mut self, row: Row, weight: i128) -> Result<()> {
        for value in &row {
            value.validate()?;
        }
        let next = self
            .0
            .get(&row)
            .copied()
            .unwrap_or(0)
            .checked_add(weight)
            .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "delta multiplicity overflow"))?;
        if next == 0 {
            self.0.remove(&row);
        } else {
            self.0.insert(row, next);
        }
        Ok(())
    }
    pub fn iter(&self) -> impl Iterator<Item = (&Row, &i128)> {
        self.0.iter()
    }
    pub fn scaled(&self, factor: i128) -> Result<Self> {
        let mut result = Self::default();
        for (row, weight) in &self.0 {
            let product = weight
                .checked_mul(factor)
                .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "delta product overflow"))?;
            result.add(row.clone(), product)?;
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, Default)]
pub struct BagRows {
    entries: PagedMap<Row, i128, MultiplicityTotal>,
}

impl BagRows {
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn get(&self, row: &Row) -> Option<&i128> {
        self.entries.get(row)
    }
    pub fn contains_key(&self, row: &Row) -> bool {
        self.entries.contains_key(row)
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Row, &i128)> {
        self.entries.iter()
    }
    pub fn iter_from(&self, offset: usize) -> BagIter<'_> {
        BagIter(self.entries.entries_from(offset))
    }
    pub fn with_prefix<'a>(
        &'a self,
        prefix: &'a Row,
    ) -> impl Iterator<Item = (&'a Row, &'a i128)> + 'a {
        self.entries
            .range(prefix, None)
            .take_while(move |(row, _)| row.starts_with(prefix))
    }
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &Row> {
        self.entries.keys()
    }
    pub fn values(&self) -> impl DoubleEndedIterator<Item = &i128> {
        self.entries.values()
    }
}

impl PartialEq for BagRows {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl Eq for BagRows {}

impl PartialEq<BTreeMap<Row, i128>> for BagRows {
    fn eq(&self, other: &BTreeMap<Row, i128>) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl PartialEq<BagRows> for BTreeMap<Row, i128> {
    fn eq(&self, other: &BagRows) -> bool {
        other == self
    }
}

impl std::ops::Index<&Row> for BagRows {
    type Output = i128;

    fn index(&self, row: &Row) -> &i128 {
        self.get(row).expect("no entry found for row")
    }
}

pub struct BagIter<'a>(PageIter<'a, Row, i128>);

impl<'a> Iterator for BagIter<'a> {
    type Item = (&'a Row, &'a i128);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for BagIter<'_> {}

impl<'a> IntoIterator for &'a BagRows {
    type Item = (&'a Row, &'a i128);
    type IntoIter = BagIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter_from(0)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Relation {
    rows: BagRows,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct MultiplicityTotal {
    // Split the low bits from the carry without increasing root alignment.
    low: [u8; 16],
    high: u64,
}

impl MultiplicityTotal {
    fn apply(&mut self, change: i128) {
        let low = u128::from_le_bytes(self.low);
        let magnitude = change.unsigned_abs();
        let (next, crossed) = if change < 0 {
            low.overflowing_sub(magnitude)
        } else {
            low.overflowing_add(magnitude)
        };
        if crossed {
            // At most usize::MAX rows each carry at most i128::MAX weight.
            self.high = if change < 0 {
                self.high.checked_sub(1)
            } else {
                self.high.checked_add(1)
            }
            .expect("relation total fits its accumulator");
        }
        self.low = next.to_le_bytes();
    }
}

fn entry_bytes(row: &Row) -> u64 {
    memory::row(row).saturating_add(80)
}

impl Relation {
    pub(crate) fn bytes(&self) -> u64 {
        // The durable result estimate includes a per-row storage allowance.
        // Copied directory and leaf storage is reserved separately at staging.
        self.rows.entries.entries_bytes()
    }
    pub(crate) fn retained_bytes(&self) -> u64 {
        (std::mem::size_of::<Self>() as u64).saturating_add(self.rows.entries.estimated_bytes())
    }

    pub(crate) fn new_row_bytes(&self, row: &Row) -> u64 {
        entry_bytes(row)
    }
    pub(crate) fn restore_add(
        &mut self,
        row: Row,
        weight: i128,
        state: &mut RebuildBudget,
        work: &mut WorkBudget,
    ) -> Result<()> {
        if weight <= 0 {
            return Err(Error::new(
                "NEGATIVE_MULTIPLICITY",
                "rebuild requires positive weights",
            ));
        }
        let next = self
            .rows
            .get(&row)
            .copied()
            .unwrap_or(0)
            .checked_add(weight)
            .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "rebuild multiplicity overflow"))?;
        let bytes = entry_bytes(&row);
        if !self.rows().contains_key(&row) {
            state.reserve(self.new_row_bytes(&row))?;
        }
        self.rows.entries.build_insert(row, next, bytes, work)?;
        self.rows.entries.metadata_mut().apply(weight);
        Ok(())
    }

    pub fn apply(&self, delta: &Delta) -> Result<Self> {
        self.apply_counted(delta, &mut WorkBudget::unbounded())
            .map(|(next, _)| next)
    }

    pub(crate) fn apply_counted(
        &self,
        delta: &Delta,
        budget: &mut WorkBudget,
    ) -> Result<(Self, usize)> {
        let building = self.rows.is_empty();
        let mut candidate = if building {
            Self::default()
        } else {
            self.rows
                .entries
                .reserve_edits(delta.len(), delta.len(), budget)?;
            self.clone()
        };
        let mut copied = 0;
        for (row, weight) in delta.iter() {
            let next = candidate
                .rows
                .get(row)
                .copied()
                .unwrap_or(0)
                .checked_add(*weight)
                .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "committed multiplicity overflow"))?;
            if next < 0 {
                return Err(Error::new(
                    "NEGATIVE_MULTIPLICITY",
                    "committed multiplicity cannot be negative",
                ));
            }
            if next == 0 {
                copied += candidate.rows.entries.remove_reserved(row, budget)?.1;
            } else {
                budget.reserve_bytes(entry_bytes(row))?;
                let row = row.clone();
                let bytes = entry_bytes(&row);
                if building {
                    candidate
                        .rows
                        .entries
                        .push_sorted(row, next, bytes, budget)?;
                } else {
                    copied += candidate
                        .rows
                        .entries
                        .insert_reserved(row, next, bytes, budget)?;
                }
            }
            candidate.rows.entries.metadata_mut().apply(*weight);
        }
        Ok((candidate, copied))
    }

    /// Return the exact total multiplicity when it fits the result transport.
    pub fn total_multiplicity(&self) -> Result<u128> {
        let total = self.rows.entries.metadata();
        if total.high != 0 {
            return Err(Error::new(
                "NUMERIC_OVERFLOW",
                "snapshot total multiplicity overflow",
            ));
        }
        Ok(u128::from_le_bytes(total.low))
    }

    pub fn rows(&self) -> &BagRows {
        &self.rows
    }
}
