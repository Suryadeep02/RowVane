use super::WorkBudget;
use crate::{
    Error, Result, Value,
    bag::Delta,
    sql::{Output, Plan},
};

pub fn filter(delta: &Delta, plan: &Plan, budget: &mut WorkBudget) -> Result<Delta> {
    let mut result = Delta::default();
    for (row, weight) in delta.iter() {
        budget.charge(1)?;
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
            budget.emit(&mut result, row.clone(), *weight)?;
        }
    }
    Ok(result)
}

pub fn project(delta: &Delta, plan: &Plan, budget: &mut WorkBudget) -> Result<Delta> {
    if plan.outputs.iter().any(|o| !matches!(o, Output::Column(_))) {
        return Err(Error::new(
            "INVALID_PLAN",
            "aggregate requires aggregate state",
        ));
    }
    let filtered = filter(delta, plan, budget)?;
    let mut result = Delta::default();
    for (row, weight) in filtered.iter() {
        let mut output = Vec::with_capacity(plan.outputs.len());
        for item in &plan.outputs {
            budget.charge(1)?;
            let Output::Column(index) = item else {
                unreachable!()
            };
            output.push(
                row.get(*index)
                    .cloned()
                    .ok_or_else(|| Error::new("ROW_SHAPE", "projection column missing"))?,
            );
        }
        budget.emit(&mut result, output, *weight)?;
    }
    Ok(result)
}
