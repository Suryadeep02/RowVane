use super::WorkBudget;
use crate::{
    Error, Result, Row, Value,
    bag::Delta,
    sql::{Output, Plan},
};

pub fn filter(delta: &Delta, plan: &Plan, budget: &mut WorkBudget) -> Result<Delta> {
    let mut result = Delta::default();
    for (row, weight) in delta.iter() {
        budget.charge(1)?;
        super::validate_input(row, plan, budget)?;
        let keep = if let Some(predicate) = &plan.predicate {
            match super::predicate::counted(predicate, row, budget)? {
                Value::Bool(Some(true)) => true,
                Value::Bool(_) => false,
                _ => {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "filter predicate must be BOOLEAN",
                    ));
                }
            }
        } else {
            true
        };
        if keep {
            budget.emit_clone(&mut result, row, *weight)?;
        }
    }
    Ok(result)
}

pub fn project(delta: &Delta, plan: &Plan, budget: &mut WorkBudget) -> Result<Delta> {
    if plan.uses_group_state() {
        return Err(Error::new(
            "INVALID_PLAN",
            "grouped or distinct projection requires aggregate state",
        ));
    }
    let filtered = filter(delta, plan, budget)?;
    let mut result = Delta::default();
    for (row, weight) in filtered.iter() {
        let output = project_row(row, plan, budget)?;
        budget.emit_reserved(&mut result, output, *weight)?;
    }
    Ok(result)
}

pub(crate) fn project_row(row: &Row, plan: &Plan, budget: &mut WorkBudget) -> Result<Row> {
    let column = |index: usize| {
        row.get(index)
            .ok_or_else(|| Error::new("ROW_SHAPE", "projection column missing"))
    };
    let mut bytes = std::mem::size_of::<Row>() as u64;
    for output in &plan.outputs {
        bytes = bytes.saturating_add(match output {
            Output::Column(index) => crate::memory::value(column(*index)?),
            Output::Expression(_) => std::mem::size_of::<Value>() as u64,
            Output::Aggregate { .. } => {
                return Err(Error::new("INVALID_PLAN", "projection contains aggregate"));
            }
        });
    }
    budget.reserve_bytes(bytes.saturating_add(80))?;
    let mut projected = Vec::with_capacity(plan.outputs.len());
    for output in &plan.outputs {
        budget.charge(1)?;
        projected.push(match output {
            Output::Column(index) => column(*index)?.clone(),
            Output::Expression(expr) => super::predicate::counted(expr, row, budget)?,
            Output::Aggregate { .. } => unreachable!("validated above"),
        });
    }
    Ok(projected)
}
