use super::WorkBudget;
use crate::{
    Error, Result, Row, Value,
    bag::{Delta, Relation},
    sql::{AggregateKind, Output, Plan},
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Cell {
    count: i128,
    sum: i128,
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct Group {
    rows: i128,
    cells: Vec<Cell>,
}
impl Group {
    fn empty(width: usize) -> Self {
        Self {
            rows: 0,
            cells: vec![Cell { count: 0, sum: 0 }; width],
        }
    }
    fn validate(&self) -> Result<()> {
        if self.rows < 0
            || self
                .cells
                .iter()
                .any(|c| c.count < 0 || c.count > self.rows || (c.count == 0 && c.sum != 0))
        {
            return Err(Error::new(
                "INVARIANT_VIOLATION",
                "invalid final aggregate counts or empty sum",
            ));
        }
        Ok(())
    }
    fn output(&self, key: &Row, plan: &Plan) -> Result<Row> {
        let mut row = Vec::with_capacity(plan.outputs.len());
        for (i, output) in plan.outputs.iter().enumerate() {
            row.push(match output {
                Output::Column(index) => {
                    let position =
                        plan.group_by
                            .iter()
                            .position(|i| i == index)
                            .ok_or_else(|| {
                                Error::new(
                                    "INVALID_PLAN",
                                    "aggregate projection is not a group key",
                                )
                            })?;
                    key.get(position)
                        .cloned()
                        .ok_or_else(|| Error::new("INVALID_PLAN", "missing group key"))?
                }
                Output::Aggregate { kind, .. } => {
                    let cell = self
                        .cells
                        .get(i)
                        .ok_or_else(|| Error::new("INVALID_PLAN", "aggregate cell missing"))?;
                    match kind {
                        AggregateKind::Count => Value::Int128(Some(cell.count)),
                        AggregateKind::Sum => Value::Int128(if cell.count == 0 {
                            None
                        } else {
                            Some(cell.sum)
                        }),
                    }
                }
            });
        }
        Ok(row)
    }
    fn reserve_output(&self, key: &Row, plan: &Plan, budget: &mut WorkBudget) -> Result<()> {
        let mut bytes = std::mem::size_of::<Row>() as u64;
        for output in &plan.outputs {
            bytes = bytes.saturating_add(match output {
                Output::Column(index) => {
                    let position = plan
                        .group_by
                        .iter()
                        .position(|i| i == index)
                        .ok_or_else(|| Error::new("INVALID_PLAN", "output is not a group key"))?;
                    crate::memory::value(
                        key.get(position)
                            .ok_or_else(|| Error::new("INVALID_PLAN", "missing group key"))?,
                    )
                }
                Output::Aggregate { .. } => std::mem::size_of::<Value>() as u64,
            });
        }
        budget.reserve_bytes(bytes)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateState {
    groups: BTreeMap<Row, Group>,
    group_by: Vec<usize>,
    outputs: Vec<Output>,
}
impl AggregateState {
    pub(crate) fn restore_row(
        &mut self,
        row: &Row,
        plan: &Plan,
        state: &mut super::RebuildBudget,
        work: &mut WorkBudget,
    ) -> Result<()> {
        self.check_plan(plan)?;
        super::validate_input(row, plan, work)?;
        let key_bytes =
            plan.group_by
                .iter()
                .try_fold(std::mem::size_of::<Row>() as u64, |n, &i| {
                    row.get(i)
                        .map(|v| n.saturating_add(crate::memory::value(v)))
                        .ok_or_else(|| Error::new("ROW_SHAPE", "missing group key"))
                })?;
        work.reserve_bytes(key_bytes)?;
        let key: Row = plan.group_by.iter().map(|&i| row[i].clone()).collect();
        if !self.groups.contains_key(&key) {
            state.reserve(key_bytes.saturating_add(
                (std::mem::size_of::<Group>()
                    + plan.outputs.len() * std::mem::size_of::<Cell>()
                    + 64) as u64,
            ))?;
        }
        let group = self
            .groups
            .entry(key)
            .or_insert_with(|| Group::empty(plan.outputs.len()));
        group.rows = group
            .rows
            .checked_add(1)
            .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "aggregate row count overflow"))?;
        for (cell, output) in group.cells.iter_mut().zip(&plan.outputs) {
            let Output::Aggregate { kind, column } = output else {
                continue;
            };
            let value = column
                .map(|i| {
                    row.get(i)
                        .ok_or_else(|| Error::new("ROW_SHAPE", "aggregate argument missing"))
                })
                .transpose()?;
            if value.is_none_or(|v| !v.is_null()) {
                cell.count = cell
                    .count
                    .checked_add(1)
                    .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "aggregate count overflow"))?;
            }
            if *kind == AggregateKind::Sum {
                let Some(Value::Int64(v)) = value else {
                    return Err(Error::new("TYPE_MISMATCH", "SUM requires INT64"));
                };
                if let Some(v) = v {
                    cell.sum = cell
                        .sum
                        .checked_add(i128::from(*v))
                        .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "SUM overflow"))?;
                }
            }
        }
        group.validate()
    }
    pub(crate) fn restore_result(
        &self,
        plan: &Plan,
        result: &mut Relation,
        state: &mut super::RebuildBudget,
    ) -> Result<()> {
        self.check_plan(plan)?;
        for (key, group) in &self.groups {
            group.validate()?;
            let mut work = state.work();
            group.reserve_output(key, plan, &mut work)?;
            let row = group.output(key, plan)?;
            if !result.rows().contains_key(&row) {
                state.reserve(crate::memory::row(&row).saturating_add(80))?;
            }
            result.restore_add(row, 1)?;
        }
        Ok(())
    }
    pub(crate) fn initial_estimated_bytes(plan: &Plan) -> u64 {
        let metadata = (std::mem::size_of::<Self>()
            + plan.group_by.len() * std::mem::size_of::<usize>()
            + plan.outputs.len() * std::mem::size_of::<Output>()) as u64;
        if plan.group_by.is_empty() {
            metadata.saturating_add(
                (std::mem::size_of::<Row>()
                    + std::mem::size_of::<Group>()
                    + plan.outputs.len() * std::mem::size_of::<Cell>()
                    + 64) as u64,
            )
        } else {
            metadata
        }
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        let metadata = (std::mem::size_of::<Self>()
            + self.group_by.len() * std::mem::size_of::<usize>()
            + self.outputs.len() * std::mem::size_of::<Output>()) as u64;
        self.groups
            .iter()
            .map(|(key, g)| {
                crate::memory::row(key).saturating_add(
                    (std::mem::size_of::<Group>()
                        + g.cells.capacity() * std::mem::size_of::<Cell>()
                        + 64) as u64,
                )
            })
            .fold(metadata, u64::saturating_add)
    }
    pub fn new(plan: &Plan) -> Result<Self> {
        if !plan
            .outputs
            .iter()
            .any(|o| matches!(o, Output::Aggregate { .. }))
            || plan
                .outputs
                .iter()
                .any(|o| matches!(o,Output::Column(i) if !plan.group_by.contains(i)))
            || plan.outputs.iter().any(|o| {
                matches!(
                    o,
                    Output::Aggregate {
                        kind: AggregateKind::Sum,
                        column: None
                    }
                )
            })
        {
            return Err(Error::new(
                "INVALID_PLAN",
                "expected valid grouped/global aggregate plan",
            ));
        }
        let mut groups = BTreeMap::new();
        if plan.group_by.is_empty() {
            groups.insert(vec![], Group::empty(plan.outputs.len()));
        }
        Ok(Self {
            groups,
            group_by: plan.group_by.clone(),
            outputs: plan.outputs.clone(),
        })
    }
    fn check_plan(&self, plan: &Plan) -> Result<()> {
        if self.group_by != plan.group_by || self.outputs != plan.outputs {
            return Err(Error::new(
                "INVALID_PLAN",
                "aggregate state belongs to another plan",
            ));
        }
        Ok(())
    }
    pub fn initial_result(&self, plan: &Plan) -> Result<Relation> {
        self.check_plan(plan)?;
        let mut delta = Delta::default();
        for (key, group) in &self.groups {
            group.validate()?;
            delta.add(group.output(key, plan)?, 1)?;
        }
        Relation::default().apply(&delta)
    }
    pub(crate) fn copy_work(&self) -> u64 {
        self.groups.len() as u64
    }

    pub fn apply(
        &self,
        delta: &Delta,
        plan: &Plan,
        budget: &mut WorkBudget,
    ) -> Result<(Self, Delta)> {
        self.check_plan(plan)?;
        // R0 candidate cloning is explicit work, not a hidden full-query rebuild.
        budget.charge(self.copy_work())?;
        budget.reserve_bytes(self.estimated_bytes())?;
        let mut next = self.clone();
        let mut touched = BTreeMap::new();
        for (row, weight) in delta.iter() {
            budget.charge(1)?;
            super::validate_input(row, plan, budget)?;
            let key_bytes = plan.group_by.iter().try_fold(
                std::mem::size_of::<Row>() as u64,
                |bytes, index| {
                    row.get(*index)
                        .map(|v| bytes.saturating_add(crate::memory::value(v)))
                        .ok_or_else(|| Error::new("ROW_SHAPE", "group key missing"))
                },
            )?;
            budget.reserve_bytes(key_bytes)?;
            let mut key = Vec::with_capacity(plan.group_by.len());
            for index in &plan.group_by {
                key.push(
                    row.get(*index)
                        .ok_or_else(|| Error::new("ROW_SHAPE", "group key missing"))?
                        .clone(),
                );
            }
            if !touched.contains_key(&key) {
                budget.reserve_bytes(key_bytes.saturating_add(80))?;
                if let Some(group) = self.groups.get(&key) {
                    group.reserve_output(&key, plan, budget)?;
                }
                let old = self
                    .groups
                    .get(&key)
                    .map(|g| g.output(&key, plan))
                    .transpose()?;
                touched.insert(key.clone(), old);
            }
            if !next.groups.contains_key(&key) {
                budget.reserve_bytes(
                    (std::mem::size_of::<Group>()
                        + plan.outputs.len() * std::mem::size_of::<Cell>()
                        + 64) as u64,
                )?;
            }
            let group = next
                .groups
                .entry(key)
                .or_insert_with(|| Group::empty(plan.outputs.len()));
            group.rows = group
                .rows
                .checked_add(*weight)
                .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "aggregate row count overflow"))?;
            for (cell, output) in group.cells.iter_mut().zip(&plan.outputs) {
                let Output::Aggregate { kind, column } = output else {
                    continue;
                };
                budget.charge(1)?;
                let value = column
                    .map(|i| {
                        row.get(i)
                            .ok_or_else(|| Error::new("ROW_SHAPE", "aggregate argument missing"))
                    })
                    .transpose()?;
                if value.is_none_or(|v| !v.is_null()) {
                    cell.count = cell
                        .count
                        .checked_add(*weight)
                        .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "non-null count overflow"))?;
                }
                if *kind == AggregateKind::Sum {
                    let Some(Value::Int64(v)) = value else {
                        return Err(Error::new("TYPE_MISMATCH", "SUM requires an INT64 cell"));
                    };
                    if let Some(v) = v {
                        let change = i128::from(*v).checked_mul(*weight).ok_or_else(|| {
                            Error::new("NUMERIC_OVERFLOW", "weighted SUM overflow")
                        })?;
                        cell.sum = cell
                            .sum
                            .checked_add(change)
                            .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "SUM overflow"))?;
                    }
                }
            }
        }
        let mut output = Delta::default();
        for (key, old) in touched {
            let group = next
                .groups
                .get(&key)
                .ok_or_else(|| Error::new("INVARIANT_VIOLATION", "touched group missing"))?;
            group.validate()?;
            let new = if group.rows == 0 && !plan.group_by.is_empty() {
                None
            } else {
                group.reserve_output(&key, plan, budget)?;
                Some(group.output(&key, plan)?)
            };
            if new.is_none() {
                next.groups.remove(&key);
            }
            if old != new {
                if let Some(row) = old {
                    budget.emit(&mut output, row, -1)?;
                }
                if let Some(row) = new {
                    budget.emit(&mut output, row, 1)?;
                }
            }
        }
        if next.groups.len() > budget.limits.max_groups {
            return Err(Error::new("GROUP_LIMIT", "candidate group limit exceeded"));
        }
        Ok((next, output))
    }
}
