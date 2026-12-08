use super::{WorkBudget, wide_sum::WideSum};
use crate::{
    DataType, Error, Result, Row, Value,
    bag::{Delta, Relation},
    sql::{AggregateKind, Output, Plan, WindowPlan},
    window::WindowPhase,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Cell {
    count: i128,
    sum: i128,
    wide: Option<Box<WideSum>>,
    values: Option<BTreeMap<Value, i128>>,
}
impl Cell {
    fn value_count(&self) -> usize {
        self.values.as_ref().map_or(0, BTreeMap::len)
    }

    fn estimated_payload(&self) -> u64 {
        let entries: u64 = self
            .values
            .iter()
            .flat_map(|values| values.keys())
            .map(value_bytes)
            .sum();
        entries.saturating_add(
            self.wide
                .as_ref()
                .map_or(0, |sum| std::mem::size_of_val(sum.as_ref()) as u64),
        )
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
        if kind == AggregateKind::Avg
            || (kind == AggregateKind::Sum && matches!(value, Some(Value::Decimal(..))))
        {
            let unscaled = match value {
                Some(Value::Decimal(_, unscaled)) => *unscaled,
                Some(Value::Int64(value)) => value.map(i128::from),
                _ => {
                    return Err(Error::new(
                        "TYPE_MISMATCH",
                        "AVG requires a numeric argument",
                    ));
                }
            };
            if let Some(unscaled) = unscaled.filter(|&value| value != 0) {
                if self.wide.is_none() {
                    reserve(std::mem::size_of::<WideSum>() as u64)?;
                }
                // Keep the reserved allocation for this group across cancellation.
                let wide = self.wide.get_or_insert_with(Box::default);
                wide.add_product(unscaled, weight)?;
            }
        } else if kind == AggregateKind::Sum {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Column, Identifier, Schema,
        limits::Limits,
        operators::RebuildBudget,
        sql::{Catalog, CatalogTable, bind},
        types::DecimalType,
    };

    #[test]
    fn reconstruction_retains_one_accumulator_through_repeated_cancellation() {
        let kind = DecimalType::new(12, 2).unwrap();
        let identifier = |name| Identifier::new(name, false).unwrap();
        let column = |name, data_type| Column {
            name: identifier(name),
            data_type,
            nullable: false,
        };
        let name = identifier("payments");
        let catalog = Catalog {
            tables: BTreeMap::from([(
                name.clone(),
                CatalogTable {
                    id: "payments".into(),
                    name,
                    schema: Schema::new(
                        vec![
                            column("id", DataType::Int64),
                            column("amount", DataType::Decimal(kind)),
                        ],
                        0,
                    )
                    .unwrap(),
                },
            )]),
        };
        let plan = bind(
            "SELECT SUM(amount) AS total, AVG(amount) AS mean FROM payments",
            &catalog,
        )
        .unwrap();
        let initial = AggregateState::initial_estimated_bytes(&plan);
        let expected = vec![
            Value::Decimal(DecimalType::new(38, 2).unwrap(), Some(0)),
            Value::Decimal(DecimalType::new(38, 6).unwrap(), Some(0)),
        ];
        let mut result = Relation::default();
        let limits = Limits {
            max_state_bytes: initial
                + 2 * std::mem::size_of::<WideSum>() as u64
                + result.new_row_bytes(&expected),
            ..Limits::default()
        };
        let mut aggregate = AggregateState::new(&plan).unwrap();
        let mut rebuild = RebuildBudget::new(initial, &limits).unwrap();
        for key in 0..30 {
            let amount = [1, -1, 0][key as usize % 3];
            let row = vec![Value::Int64(Some(key)), Value::Decimal(kind, Some(amount))];
            let mut work = rebuild.work();
            aggregate
                .restore_row(&row, &plan, &mut rebuild, &mut work)
                .unwrap();
        }
        aggregate
            .restore_result(&plan, &mut result, &mut rebuild)
            .unwrap();
        assert_eq!(result.rows(), &BTreeMap::from([(expected, 1)]));
    }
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
                    || (c.count == 0
                        && (c.sum != 0 || c.wide.as_deref().is_some_and(|sum| !sum.is_zero())))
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
                Output::Aggregate { kind, column } => {
                    let cell = self
                        .cells
                        .get(i)
                        .ok_or_else(|| Error::new("INVALID_PLAN", "aggregate cell missing"))?;
                    match kind {
                        AggregateKind::Count => Value::Int128(Some(cell.count)),
                        AggregateKind::CountDistinct => {
                            Value::Int128(Some(cell.value_count() as i128))
                        }
                        AggregateKind::Sum | AggregateKind::Avg => {
                            let data_type = plan.output_schema[i].data_type;
                            if cell.count == 0 {
                                Value::typed_null(data_type)
                            } else if let DataType::Decimal(decimal) = data_type {
                                let sum = cell.wide.as_deref().copied().unwrap_or_default();
                                let unscaled = if *kind == AggregateKind::Sum {
                                    sum.as_signed()?
                                } else {
                                    let source = column
                                        .and_then(|index| plan.input_type(index))
                                        .ok_or_else(|| {
                                            Error::new(
                                                "INVALID_PLAN",
                                                "average argument type is missing",
                                            )
                                        })?;
                                    let scale = match source {
                                        DataType::Int64 => 0,
                                        DataType::Decimal(decimal) => decimal.scale(),
                                        _ => {
                                            return Err(Error::new(
                                                "INVALID_PLAN",
                                                "average argument is not numeric",
                                            ));
                                        }
                                    };
                                    let increase =
                                        decimal.scale().checked_sub(scale).ok_or_else(|| {
                                            Error::new(
                                                "INVALID_PLAN",
                                                "average result scale is too small",
                                            )
                                        })?;
                                    sum.average(cell.count, increase)?
                                };
                                decimal.check(unscaled)?;
                                Value::Decimal(decimal, Some(unscaled))
                            } else {
                                Value::Int128(Some(cell.sum))
                            }
                        }
                        AggregateKind::Min | AggregateKind::Max => cell
                            .extreme(*kind)
                            .cloned()
                            .unwrap_or_else(|| Value::typed_null(plan.output_schema[i].data_type)),
                    }
                }
                Output::Expression(_) => unreachable!("validated grouped plan"),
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
                Output::Aggregate { kind, .. } => {
                    let cell = &self.cells[index];
                    if *kind == AggregateKind::Avg {
                        budget.charge(
                            cell.wide
                                .as_deref()
                                .copied()
                                .unwrap_or_default()
                                .average_work(cell.count),
                        )?;
                    }
                    cell.extreme(*kind)
                        .map_or(std::mem::size_of::<Value>() as u64, crate::memory::value)
                }
                Output::Expression(_) => unreachable!("validated grouped plan"),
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
    window: Option<Box<WindowPlan>>,
    bound_types: Option<Box<[DataType]>>,
}

fn plan_types(plan: &Plan) -> impl Iterator<Item = DataType> + '_ {
    plan.inputs
        .iter()
        .flat_map(|input| input.schema.columns())
        .chain(&plan.output_schema)
        .map(|column| column.data_type)
}

fn group_key(plan: &Plan, row: &Row, budget: &mut WorkBudget) -> Result<(Row, u64)> {
    let window = plan.window.as_deref();
    let bucket = window
        .map(|window| {
            budget.charge(1)?;
            Ok(Value::TimestampUtc(Some(window.bounds(row)?.start)))
        })
        .transpose()?;
    let value = |index| {
        if window.is_some_and(|window| index == window.group_column) {
            bucket.as_ref()
        } else {
            row.get(index)
        }
        .ok_or_else(|| Error::new("ROW_SHAPE", "group key missing"))
    };
    let bytes = plan
        .group_by
        .iter()
        .try_fold(std::mem::size_of::<Row>() as u64, |bytes, &index| {
            value(index).map(|v| bytes.saturating_add(crate::memory::value(v)))
        })?;
    budget.reserve_bytes(bytes)?;
    let mut key = Vec::with_capacity(plan.group_by.len());
    for &index in &plan.group_by {
        key.push(value(index)?.clone());
    }
    Ok((key, bytes))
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
        let (key, key_bytes) = group_key(plan, row, work)?;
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
            result.restore_add(row, 1, state, &mut work)?;
        }
        Ok(())
    }
    pub(crate) fn initial_estimated_bytes(plan: &Plan) -> u64 {
        let counted_types = if plan.uses_counted_state()
            || plan.uses_decimal_semantics()
            || plan.window.is_some()
        {
            plan_types(plan).count()
        } else {
            0
        };
        let metadata = (std::mem::size_of::<Self>()
            + plan
                .window
                .as_ref()
                .map_or(0, |window| std::mem::size_of_val(window.as_ref()))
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
            + self
                .window
                .as_ref()
                .map_or(0, |window| std::mem::size_of_val(window.as_ref()))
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
                    .saturating_add(g.cells.iter().map(Cell::estimated_payload).sum())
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
                    Output::Expression(_)
                        | Output::Aggregate {
                            kind: AggregateKind::Sum
                                | AggregateKind::Avg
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
            window: plan.window.clone(),
            bound_types: (plan.uses_counted_state()
                || plan.uses_decimal_semantics()
                || plan.window.is_some())
            .then(|| plan_types(plan).collect()),
        })
    }
    fn check_plan(&self, plan: &Plan) -> Result<()> {
        if self.group_by != plan.group_by
            || self.outputs != plan.outputs
            || self.distinct != plan.distinct
            || self.window != plan.window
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
        self.initial_result_budgeted(plan, &mut WorkBudget::unbounded())
    }
    pub(crate) fn initial_result_budgeted(
        &self,
        plan: &Plan,
        budget: &mut WorkBudget,
    ) -> Result<Relation> {
        self.check_plan(plan)?;
        let mut delta = Delta::default();
        for (key, group) in &self.groups {
            group.validate()?;
            group.reserve_output(key, plan, budget)?;
            budget.emit_reserved(&mut delta, group.output(key, plan)?, 1)?;
        }
        Relation::default()
            .apply_counted(&delta, budget)
            .map(|(result, _)| result)
    }
    pub(crate) fn copy_work(&self) -> u64 {
        (self.groups.len() as u64).saturating_add(self.payload_copy_work())
    }

    pub(crate) fn counted_copy_work(&self) -> u64 {
        if self.distinct {
            self.copy_work()
        } else {
            self.payload_copy_work()
        }
    }

    fn payload_copy_work(&self) -> u64 {
        self.groups
            .values()
            .flat_map(|group| &group.cells)
            .map(|cell| cell.value_count() as u64 + u64::from(cell.wide.is_some()))
            .fold(0, u64::saturating_add)
    }

    fn retained_value_count(&self) -> usize {
        self.groups
            .values()
            .flat_map(|group| &group.cells)
            .map(Cell::value_count)
            .sum()
    }

    pub(crate) fn expire_windows(
        &mut self,
        plan: &Plan,
        watermark: i64,
        budget: &mut WorkBudget,
    ) -> Result<Delta> {
        self.check_plan(plan)?;
        let window = plan
            .window
            .as_deref()
            .ok_or_else(|| Error::new("INVALID_PLAN", "missing window geometry"))?;
        let width = plan.outputs.len() as u64;
        budget.charge(width)?;
        let group_columns = plan
            .outputs
            .iter()
            .filter(|output| matches!(output, Output::Column(_)))
            .count() as u64;
        // Output reservation and construction both look up projected group keys.
        let output_work = width * 3 + group_columns * plan.group_by.len() as u64 * 2;
        let mut output = Delta::default();
        while let Some((key, group)) = self.groups.first_key_value() {
            budget.charge(1)?;
            let Some(Value::TimestampUtc(Some(start))) = key.first() else {
                return Err(Error::new(
                    "INVALID_PLAN",
                    "window must be the first group key",
                ));
            };
            let bounds = window.geometry.bounds(*start)?;
            if window.geometry.phase(bounds, Some(watermark)) != WindowPhase::Expired {
                break;
            }
            budget.charge(output_work)?;
            group.reserve_output(key, plan, budget)?;
            budget.reserve_bytes(80)?;
            budget.emit_reserved(&mut output, group.output(key, plan)?, -1)?;
            self.groups.pop_first();
        }
        Ok(output)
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
            let (key, key_bytes) = group_key(plan, row, budget)?;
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
