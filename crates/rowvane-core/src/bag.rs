use crate::{Error, Result, Row};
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

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Relation(BTreeMap<Row, i128>);
impl Relation {
    // Only for an unpublished reconstruction root. Failure discards that root;
    // normal transactional maintenance continues to use atomic apply().
    pub(crate) fn restore_add(&mut self, row: Row, weight: i128) -> Result<()> {
        if weight <= 0 {
            return Err(Error::new(
                "NEGATIVE_MULTIPLICITY",
                "rebuild requires positive weights",
            ));
        }
        let next = self
            .0
            .get(&row)
            .copied()
            .unwrap_or(0)
            .checked_add(weight)
            .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "rebuild multiplicity overflow"))?;
        self.0.insert(row, next);
        Ok(())
    }
    pub fn apply(&self, delta: &Delta) -> Result<Self> {
        let mut candidate = self.clone();
        for (row, weight) in delta.iter() {
            let next = candidate
                .0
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
                candidate.0.remove(row);
            } else {
                candidate.0.insert(row.clone(), next);
            }
        }
        Ok(candidate)
    }
    pub fn rows(&self) -> &BTreeMap<Row, i128> {
        &self.0
    }
}
