use super::WorkBudget;
use crate::{
    DataType, Error, Result, Row, Value,
    bag::{Delta, Relation},
    sql::{AggregateKind, Output, Plan},
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Cell {
    count: i128,
    sum: i128,
    values: Option<BTreeMap<Value, i128>>,
}
impl Cell {
    fn value_count(&self) -> usize {
        self.values.as_ref().map_or(0, BTreeMap::len)
    }

    fn estimated_values(&self) -> u64 {
        self.values
            .iter()
            .flat_map(|values| values.keys())
            .map(value_bytes)
            .sum()
    }

    fn comparison_work(&self, value: &Value) -> u64 {
        let width = match value {
            Value::Text(Some(text)) => text.len() as u64 + 1,
            _ => 1,
        };
        width.saturating_mul(32 * u64::from(self.value_count().max(1).ilog2() + 1))
    }

    fn extreme(&self, kind: AggregateKind) -> Option<&Value> {
        let values = self.values.as_ref()?;
        match kind {
            AggregateKind::Min => values.first_key_value(),
            AggregateKind::Max => values.last_key_value(),
            _ => None,
        }
        .map(|(value, _)| value)
    }

    fn update(
        &mut self,
        kind: AggregateKind,
        value: Option<&Value>,
        weight: i128,
        reserve: impl FnOnce(u64) -> Result<()>,
    ) -> Result<()> {
        if value.is_none_or(|value| !value.is_null()) {
            self.count = self
                .count
                .checked_add(weight)
                .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "non-null count overflow"))?;
        }
        if kind == AggregateKind::Sum {
            let Some(Value::Int64(value)) = value else {
                return Err(Error::new("TYPE_MISMATCH", "SUM requires INT64"));
            };
            if let Some(value) = value {
                let change = i128::from(*value)
                    .checked_mul(weight)
                    .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "weighted SUM overflow"))?;
                self.sum = self
                    .sum
                    .checked_add(change)
                    .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "SUM overflow"))?;
            }
        } else if kind.counts_values()
            && let Some(value) = value.filter(|value| !value.is_null())
        {
            let values = self.values.get_or_insert_with(BTreeMap::new);
            if let Some(count) = values.get_mut(value) {
                let new = count.checked_add(weight).ok_or_else(|| {
                    Error::new("NUMERIC_OVERFLOW", "aggregate value count overflow")
                })?;
                if new < 0 {
                    return Err(excess_retraction());
                }
                if new == 0 {
                    values.remove(value);
                } else {
                    *count = new;
                }
            } else if weight < 0 {
                return Err(excess_retraction());
            } else if weight > 0 {
                reserve(value_bytes(value))?;
                values.insert(value.clone(), weight);
            }
            if values.is_empty() {
                self.values = None;
            }
        }
        Ok(())
    }
}

fn value_bytes(value: &Value) -> u64 {
    crate::memory::value(value).saturating_add(96)
}

fn excess_retraction() -> Error {
    Error::new(
        "INVARIANT_VIOLATION",
        "aggregate retracts more occurrences than it retains",
    )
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
            cells: vec![Cell::default(); width],
        }
    }
    fn validate(&self) -> Result<()> {
        if self.rows < 0
            || self.cells.iter().any(|c| {
                c.count < 0
                    || c.count > self.rows
                    || c.value_count() as i128 > c.count
                    || (c.count == 0 && c.sum != 0)
            })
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
                        AggregateKind::CountDistinct => {
                            Value::Int128(Some(cell.value_count() as i128))
                        }
                        AggregateKind::Sum => Value::Int128(if cell.count == 0 {
                            None
                        } else {
                            Some(cell.sum)
                        }),
                        AggregateKind::Min | AggregateKind::Max => cell
                            .extreme(*kind)
                            .cloned()
                            .unwrap_or_else(|| Value::typed_null(plan.output_schema[i].data_type)),
                    }
                }
            });
        }
        Ok(row)
    }
    fn reserve_output(&self, key: &Row, plan: &Plan, budget: &mut WorkBudget) -> Result<()> {
        let mut bytes = std::mem::size_of::<Row>() as u64;
        for (index, output) in plan.outputs.iter().enumerate() {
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
                Output::Aggregate { kind, .. } => self.cells[index]
                    .extreme(*kind)
                    .map_or(std::mem::size_of::<Value>() as u64, crate::memory::value),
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
    distinct: bool,
    bound_types: Option<Box<[DataType]>>,
}

fn plan_types(plan: &Plan) -> impl Iterator<Item = DataType> + '_ {
    plan.inputs
        .iter()
        .flat_map(|input| input.schema.columns())
        .chain(&plan.output_schema)
        .map(|column| column.data_type)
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
            cell.update(*kind, value, 1, |bytes| state.reserve(bytes))?;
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
        let counted_types = if plan.uses_counted_state() {
            plan_types(plan).count()
        } else {
            0
        };
        let metadata = (std::mem::size_of::<Self>()
            + plan.group_by.len() * std::mem::size_of::<usize>()
            + counted_types * std::mem::size_of::<DataType>()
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
            + self
                .bound_types
                .as_ref()
                .map_or(0, |types| std::mem::size_of_val(types.as_ref()))
            + self.outputs.len() * std::mem::size_of::<Output>()) as u64;
        self.groups
            .iter()
            .map(|(key, g)| {
                crate::memory::row(key)
                    .saturating_add(
                        (std::mem::size_of::<Group>()
                            + g.cells.capacity() * std::mem::size_of::<Cell>()
                            + 64) as u64,
                    )
                    .saturating_add(g.cells.iter().map(Cell::estimated_values).sum())
            })
            .fold(metadata, u64::saturating_add)
    }
    pub fn new(plan: &Plan) -> Result<Self> {
        if !plan.uses_group_state()
            || plan.output_schema.len() != plan.outputs.len()
            || (plan.distinct && plan.group_by.is_empty())
            || plan
                .outputs
                .iter()
                .any(|o| matches!(o,Output::Column(i) if !plan.group_by.contains(i)))
            || plan.outputs.iter().any(|o| {
                matches!(
                    o,
                    Output::Aggregate {
                        kind: AggregateKind::Sum
                            | AggregateKind::Min
                            | AggregateKind::Max
                            | AggregateKind::CountDistinct,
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
            distinct: plan.distinct,
            bound_types: plan
                .uses_counted_state()
                .then(|| plan_types(plan).collect()),
        })
    }
    fn check_plan(&self, plan: &Plan) -> Result<()> {
        if self.group_by != plan.group_by
            || self.outputs != plan.outputs
            || self.distinct != plan.distinct
            || plan.output_schema.len() != plan.outputs.len()
            || self
                .bound_types
                .as_ref()
                .is_some_and(|types| !types.iter().copied().eq(plan_types(plan)))
        {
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
        (self.groups.len() as u64).saturating_add(self.retained_value_count() as u64)
    }

    pub(crate) fn counted_copy_work(&self) -> u64 {
        if self.distinct {
            self.copy_work()
        } else {
            self.retained_value_count() as u64
        }
    }

    fn retained_value_count(&self) -> usize {
        self.groups
            .values()
            .flat_map(|group| &group.cells)
            .map(Cell::value_count)
            .sum()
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
                if kind.counts_values()
                    && let Some(value) = value.filter(|value| !value.is_null())
                {
                    budget.charge(cell.comparison_work(value))?;
                }
                cell.update(*kind, value, *weight, |bytes| budget.reserve_bytes(bytes))?;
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
        if next.retained_value_count() > budget.limits.max_groups {
            return Err(Error::new(
                "AGGREGATE_VALUE_LIMIT",
                "candidate retained distinct value limit exceeded",
            ));
        }
        Ok((next, output))
    }
}
