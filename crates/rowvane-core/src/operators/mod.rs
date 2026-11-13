mod aggregate;
mod join;
pub use join::{Arrangement, join_delta};
mod predicate;
pub use aggregate::AggregateState;
mod projection;
use crate::{Error, Result, Row, bag::Delta, limits::Limits};
pub use predicate::evaluate;
pub use projection::{filter, project};

#[derive(Clone, Debug)]
pub struct WorkBudget {
    pub(crate) limits: Limits,
    used: u64,
}
impl WorkBudget {
    pub fn new(limits: &Limits) -> Self {
        Self {
            limits: limits.clone(),
            used: 0,
        }
    }
    pub fn used(&self) -> u64 {
        self.used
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
        self.charge(1)?;
        if weight != 0 && !delta.contains(&row) && delta.len() >= self.limits.max_delta_rows {
            return Err(Error::new(
                "DELTA_LIMIT",
                "distinct staged delta row limit exceeded",
            ));
        }
        delta.add(row, weight)
    }
}
