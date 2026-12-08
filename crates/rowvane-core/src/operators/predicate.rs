use super::WorkBudget;
use crate::{
    DataType, Error, Result, Value,
    limits::Limits,
    sql::{BinaryOp, Expr, ExprKind},
};

pub fn evaluate(expr: &Expr, row: &[Value]) -> Result<Value> {
    counted(expr, row, &mut WorkBudget::new(&Limits::default()))
}
pub(super) fn counted(expr: &Expr, row: &[Value], budget: &mut WorkBudget) -> Result<Value> {
    eval(expr, row, budget, 0)
}

fn truth(value: Value) -> Result<Option<bool>> {
    if let Value::Bool(v) = value {
        Ok(v)
    } else {
        Err(Error::new("TYPE_MISMATCH", "predicate requires BOOLEAN"))
    }
}

fn eval(expr: &Expr, row: &[Value], budget: &mut WorkBudget, depth: usize) -> Result<Value> {
    if depth > 32 {
        return Err(Error::new("WORK_LIMIT", "bound expression depth exceeded"));
    }
    budget.charge(1)?;
    let value = match &expr.kind {
        ExprKind::Column(index) => row
            .get(*index)
            .cloned()
            .ok_or_else(|| Error::new("ROW_SHAPE", "bound column missing from row"))?,
        ExprKind::Literal(v) => v.clone(),
        ExprKind::Not(e) => Value::Bool(truth(eval(e, row, budget, depth + 1)?)?.map(|v| !v)),
        ExprKind::IsNull { expr: e, negated } => {
            Value::Bool(Some(eval(e, row, budget, depth + 1)?.is_null() != *negated))
        }
        ExprKind::Binary { op, left, right } => {
            let left = eval(left, row, budget, depth + 1)?;
            let right = eval(right, row, budget, depth + 1)?;
            if matches!(op, BinaryOp::And | BinaryOp::Or) {
                let (l, r) = (truth(left)?, truth(right)?);
                Value::Bool(match op {
                    BinaryOp::And => {
                        if l == Some(false) || r == Some(false) {
                            Some(false)
                        } else if l == Some(true) && r == Some(true) {
                            Some(true)
                        } else {
                            None
                        }
                    }
                    BinaryOp::Or => {
                        if l == Some(true) || r == Some(true) {
                            Some(true)
                        } else if l == Some(false) && r == Some(false) {
                            Some(false)
                        } else {
                            None
                        }
                    }
                    _ => unreachable!(),
                })
            } else if matches!(op, BinaryOp::Add | BinaryOp::Subtract) {
                let (Value::Decimal(ty, left), Value::Decimal(other, right)) = (left, right) else {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "arithmetic requires DECIMAL operands",
                    ));
                };
                if ty != other {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "decimal operands must have the same precision and scale",
                    ));
                }
                let value = left
                    .zip(right)
                    .map(|(left, right)| {
                        let computed = if *op == BinaryOp::Add {
                            left.checked_add(right)
                        } else {
                            left.checked_sub(right)
                        };
                        computed.ok_or_else(|| {
                            Error::new(
                                "NUMERIC_OVERFLOW",
                                "decimal arithmetic exceeds its numeric range",
                            )
                        })
                    })
                    .transpose()?;
                Value::Decimal(ty, value)
            } else {
                if left.data_type() != right.data_type() {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "comparison operand types differ",
                    ));
                }
                if left.data_type() == DataType::Bool && !matches!(op, BinaryOp::Eq | BinaryOp::Ne)
                {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "BOOLEAN ordering is unsupported",
                    ));
                }
                if left.is_null() || right.is_null() {
                    Value::Bool(None)
                } else {
                    Value::Bool(Some(match op {
                        BinaryOp::Eq => left == right,
                        BinaryOp::Ne => left != right,
                        BinaryOp::Lt => left < right,
                        BinaryOp::Le => left <= right,
                        BinaryOp::Gt => left > right,
                        BinaryOp::Ge => left >= right,
                        _ => unreachable!(),
                    }))
                }
            }
        }
    };
    value.validate()?;
    if value.data_type() != expr.data_type {
        return Err(Error::new(
            "TYPE_MISMATCH",
            "row value differs from bound expression type",
        ));
    }
    if value.is_null() && !expr.nullable {
        return Err(Error::new(
            "NULL_VIOLATION",
            "unexpected NULL in non-null expression",
        ));
    }
    Ok(value)
}
