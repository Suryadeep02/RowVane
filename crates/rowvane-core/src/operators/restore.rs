//! Persistent private state and transient per-row work are separate budgets.
//! No growing published root is cloned and no fan-out delta is materialized.
use super::WorkBudget;
use crate::{Error, Result, limits::Limits};
pub(crate) struct RebuildBudget {
    pub bytes: u64,
    limits: Limits,
}
impl RebuildBudget {
    pub fn new(bytes: u64, limits: &Limits) -> Result<Self> {
        let mut result = Self {
            bytes: 0,
            limits: limits.recovery(),
        };
        result.reserve(bytes)?;
        Ok(result)
    }
    pub fn reserve(&mut self, bytes: u64) -> Result<()> {
        let next = self.bytes.saturating_add(bytes);
        if next > self.limits.max_state_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "private rebuild state exceeds configured estimate",
            ));
        }
        self.bytes = next;
        Ok(())
    }
    pub fn work(&self) -> WorkBudget {
        WorkBudget::new(&self.limits)
    }
}

pub(crate) fn restore_keep(
    row: &crate::Row,
    plan: &crate::sql::Plan,
    work: &mut WorkBudget,
) -> Result<bool> {
    super::validate_input(row, plan, work)?;
    if let Some(predicate) = &plan.predicate {
        // At most two expression branches coexist at each bounded depth. Charge
        // source cells and literal/AST storage before predicate clones.
        work.reserve_bytes(predicate_bytes(predicate, row, 0)?)?;
        match super::predicate::counted(predicate, row, work)? {
            crate::Value::Bool(value) => Ok(value == Some(true)),
            _ => Err(Error::new("TYPE_MISMATCH", "filter must be BOOLEAN")),
        }
    } else {
        Ok(true)
    }
}

fn predicate_bytes(expr: &crate::sql::Expr, row: &crate::Row, depth: u8) -> Result<u64> {
    use crate::sql::ExprKind;
    if depth > 32 {
        return Err(Error::new("INVALID_PLAN", "predicate depth exceeded"));
    }
    Ok(match &expr.kind {
        ExprKind::Column(i) => crate::memory::value(
            row.get(*i)
                .ok_or_else(|| Error::new("ROW_SHAPE", "predicate column missing"))?,
        ),
        ExprKind::Literal(v) => crate::memory::value(v),
        ExprKind::Binary { left, right, .. } => predicate_bytes(left, row, depth + 1)?
            .saturating_add(predicate_bytes(right, row, depth + 1)?)
            .saturating_add(64),
        ExprKind::Not(e) | ExprKind::IsNull { expr: e, .. } => {
            predicate_bytes(e, row, depth + 1)?.saturating_add(64)
        }
    })
}
