mod aggregate;
mod join;
pub use join::{Arrangement, join_delta};
pub(crate) use join::{JoinProbe, join_delta_observed, joined_row, left_join_delta, null_row};
mod predicate;
pub use aggregate::AggregateState;
mod projection;
mod restore;
mod wide_sum;
use crate::{Error, Result, Row, bag::Delta, limits::Limits};
pub use predicate::evaluate;
pub(crate) use projection::project_row;
pub use projection::{filter, project};
pub(crate) use restore::{RebuildBudget, restore_keep};

fn validate_input(row: &Row, plan: &crate::sql::Plan, budget: &mut WorkBudget) -> Result<()> {
    let width = plan
        .inputs
        .iter()
        .try_fold(0usize, |width, input| {
            width.checked_add(input.schema.columns().len())
        })
        .ok_or_else(|| Error::new("INVALID_PLAN", "input width overflow"))?;
    if row.len() != width {
        return Err(Error::new(
            "ROW_SHAPE",
            "operator row width differs from bound input",
        ));
    }
    let mut offset = 0;
    for (side, input) in plan.inputs.iter().enumerate() {
        let end = offset + input.schema.columns().len();
        budget.charge((end - offset) as u64)?;
        let values = &row[offset..end];
        let null_extended = side == 1
            && plan
                .join
                .as_ref()
                .is_some_and(|join| join.kind == crate::sql::JoinKind::Left)
            && values
                .iter()
                .zip(input.schema.columns())
                .all(|(value, column)| value.is_null() && value.data_type() == column.data_type);
        if !null_extended {
            input.schema.validate(values)?;
        }
        offset = end;
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct WorkBudget {
    pub(crate) limits: Limits,
    used: u64,
    staged_bytes: u64,
    pub(crate) result_rows_copied: usize,
}
impl WorkBudget {
    pub(crate) fn unbounded() -> Self {
        Self::new(&Limits {
            max_staged_bytes: u64::MAX,
            ..Limits::default().recovery()
        })
    }

    pub fn new(limits: &Limits) -> Self {
        Self {
            limits: limits.clone(),
            used: 0,
            staged_bytes: 0,
            result_rows_copied: 0,
        }
    }
    pub fn used(&self) -> u64 {
        self.used
    }
    pub fn staged_bytes(&self) -> u64 {
        self.staged_bytes
    }
    pub(crate) fn reserve_bytes(&mut self, bytes: u64) -> Result<()> {
        let next = self
            .staged_bytes
            .checked_add(bytes)
            .ok_or_else(|| Error::new("MEMORY_LIMIT", "staging estimate overflow"))?;
        if next > self.limits.max_staged_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "staging byte estimate exceeds limit",
            ));
        }
        self.staged_bytes = next;
        Ok(())
    }
    pub(crate) fn charge(&mut self, units: u64) -> Result<()> {
        let next = self
            .used
            .checked_add(units)
            .ok_or_else(|| Error::new("WORK_LIMIT", "work counter overflow"))?;
        if next > self.limits.max_work {
            return Err(Error::new("WORK_LIMIT", "transaction work budget exceeded"));
        }
        self.used = next;
        Ok(())
    }
    pub(crate) fn emit(&mut self, delta: &mut Delta, row: Row, weight: i128) -> Result<()> {
        self.reserve_bytes(crate::memory::row(&row).saturating_add(80))?;
        self.emit_reserved(delta, row, weight)
    }
    pub(crate) fn emit_clone(&mut self, delta: &mut Delta, row: &Row, weight: i128) -> Result<()> {
        self.reserve_bytes(crate::memory::row(row).saturating_add(80))?;
        self.emit_reserved(delta, row.clone(), weight)
    }
    pub(crate) fn emit_reserved(
        &mut self,
        delta: &mut Delta,
        row: Row,
        weight: i128,
    ) -> Result<()> {
        self.charge(1)?;
        self.emit_charged(delta, row, weight)
    }
    fn emit_charged(&self, delta: &mut Delta, row: Row, weight: i128) -> Result<()> {
        if weight != 0 && !delta.contains(&row) && delta.len() >= self.limits.max_delta_rows {
            return Err(Error::new(
                "DELTA_LIMIT",
                "distinct staged delta row limit exceeded",
            ));
        }
        delta.add(row, weight)
    }
    pub(crate) fn reserve_delta(&mut self, delta: &Delta) -> Result<()> {
        for (row, _) in delta.iter() {
            self.reserve_bytes(crate::memory::row(row).saturating_add(80))?;
        }
        Ok(())
    }
}
