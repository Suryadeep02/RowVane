//! Conservative logical allocation estimates, not an OS/RSS hard limit.
use crate::{
    Column, Row, Schema, Value,
    bag::Relation,
    sql::{Expr, ExprKind, Plan},
};
use std::mem::size_of;
pub(crate) fn value(v: &Value) -> u64 {
    (size_of::<Value>() as u64).saturating_add(match v {
        Value::Text(Some(s)) => s.capacity() as u64,
        _ => 0,
    })
}
pub(crate) fn row(r: &Row) -> u64 {
    (size_of::<Row>() as u64)
        .saturating_add(r.iter().map(value).fold(0, u64::saturating_add))
        .saturating_add((r.capacity().saturating_sub(r.len()) * size_of::<Value>()) as u64)
}
pub(crate) fn columns(c: &[Column]) -> u64 {
    c.iter()
        .map(|c| (size_of::<Column>() as u64).saturating_add(c.name.as_str().len() as u64))
        .fold(0, u64::saturating_add)
}
pub(crate) fn schema(s: &Schema) -> u64 {
    (size_of::<Schema>() as u64).saturating_add(columns(s.columns()))
}
pub(crate) fn relation(r: &Relation) -> u64 {
    (size_of::<Relation>() as u64).saturating_add(
        r.rows()
            .keys()
            .map(|r| row(r).saturating_add(80))
            .fold(0, u64::saturating_add),
    )
}
fn expr(e: &Expr) -> u64 {
    let mut stack = vec![e];
    let mut bytes = 0_u64;
    let mut nodes = 0;
    while let Some(e) = stack.pop() {
        nodes += 1;
        if nodes > 2_000 {
            return u64::MAX;
        }
        bytes = bytes.saturating_add(size_of::<Expr>() as u64);
        match &e.kind {
            ExprKind::Literal(v) => bytes = bytes.saturating_add(value(v)),
            ExprKind::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            ExprKind::Not(e) | ExprKind::IsNull { expr: e, .. } => stack.push(e),
            ExprKind::Column(_) => {}
        }
    }
    bytes
}
pub(crate) fn plan(p: &Plan) -> u64 {
    let mut bytes = (size_of::<Plan>() as u64)
        .saturating_add(columns(&p.output_schema))
        .saturating_add((p.group_by.len() * size_of::<usize>()) as u64)
        .saturating_add((p.outputs.len() * size_of::<crate::sql::Output>()) as u64);
    for input in &p.inputs {
        bytes = bytes.saturating_add(schema(&input.schema)).saturating_add(
            (input.id.len() + input.name.as_str().len() + input.qualifier.as_str().len() + 80)
                as u64,
        );
    }
    if let Some(e) = &p.predicate {
        bytes = bytes.saturating_add(expr(e));
    }
    if let Some(window) = &p.window {
        bytes = bytes.saturating_add(size_of_val(window.as_ref()) as u64);
    }
    if let Some(rolling) = &p.rolling {
        bytes = bytes.saturating_add(size_of_val(rolling.as_ref()) as u64);
    }
    for output in &p.outputs {
        if let crate::sql::Output::Expression(e) = output {
            bytes = bytes.saturating_add(expr(e));
        }
    }
    bytes
}
