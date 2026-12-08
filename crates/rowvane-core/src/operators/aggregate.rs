use super::{WorkBudget, wide_sum::WideSum};
use crate::{
    DataType, Error, Result, Row, Value,
    bag::{Delta, Relation},
    paged_map::PagedMap,
    sql::{AggregateKind, Output, Plan, WindowPlan},
    window::WindowPhase,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CountedValues {
    counts: BTreeMap<Value, i128>,
    bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Cell {
    count: i128,
    sum: i128,
    wide: Option<Box<WideSum>>,
    values: Option<Box<CountedValues>>,
}
impl Cell {
    fn value_count(&self) -> usize {
        self.values.as_ref().map_or(0, |values| values.counts.len())
    }

    fn estimated_payload(&self) -> u64 {
        self.values
            .as_ref()
            .map_or(0, |values| {
                values
                    .bytes
                    .saturating_add(std::mem::size_of::<CountedValues>() as u64)
            })
            .saturating_add(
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
        let values = &self.values.as_ref()?.counts;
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
            if self.values.is_none() && weight <= 0 {
                return if weight < 0 {
                    Err(excess_retraction())
                } else {
                    Ok(())
                };
            }
            let entry_bytes = value_bytes(value);
            if self.values.is_none() {
                reserve(entry_bytes.saturating_add(std::mem::size_of::<CountedValues>() as u64))?;
                let owned = value.clone();
                self.values = Some(Box::new(CountedValues {
                    bytes: value_bytes(&owned),
                    counts: BTreeMap::from([(owned, weight)]),
                }));
                return Ok(());
            }
            let values = self.values.as_mut().expect("existing counted values");
            if let Some(count) = values.counts.get_mut(value) {
                let new = count.checked_add(weight).ok_or_else(|| {
                    Error::new("NUMERIC_OVERFLOW", "aggregate value count overflow")
                })?;
                if new < 0 {
                    return Err(excess_retraction());
                }
                if new == 0 {
                    let (removed, _) = values
                        .counts
                        .remove_entry(value)
                        .expect("located aggregate value");
                    values.bytes -= value_bytes(&removed);
                } else {
                    *count = new;
                }
            } else if weight < 0 {
                return Err(excess_retraction());
            } else if weight > 0 {
                reserve(value_bytes(value))?;
                let owned = value.clone();
                values.bytes += value_bytes(&owned);
                values.counts.insert(owned, weight);
            }
            if values.counts.is_empty() {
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
    fn bytes(&self) -> u64 {
        ((std::mem::size_of::<Self>() + self.cells.capacity() * std::mem::size_of::<Cell>() + 64)
            as u64)
            .saturating_add(self.cells.iter().map(Cell::estimated_payload).sum())
    }

    fn retained_values(&self) -> usize {
        self.cells.iter().map(Cell::value_count).sum()
    }

    fn reserve_copy(&self, budget: &mut WorkBudget) -> Result<()> {
        let wide = self.cells.iter().filter(|cell| cell.wide.is_some()).count();
        budget.charge((1 + self.retained_values() + wide) as u64)?;
        budget.reserve_bytes(self.bytes())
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
    groups: PagedMap<Row, Group>,
    retained_values: usize,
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
        let mut updated_values = self.retained_values;
        if self.groups.update_build(&key, |group| {
            updated_values -= group.retained_values();
            update_group(group, row, 1, plan, work, Some(state))?;
            group.validate()?;
            updated_values += group.retained_values();
            Ok(key_bytes.saturating_add(group.bytes()))
        })? {
            self.retained_values = updated_values;
            return Ok(());
        }
        let group_bytes = key_bytes.saturating_add(empty_group_bytes(plan));
        state.reserve(group_bytes)?;
        let mut group = Group::empty(plan.outputs.len());
        update_group(&mut group, row, 1, plan, work, Some(state))?;
        group.validate()?;
        self.retained_values += group.retained_values();
        let bytes = key_bytes.saturating_add(group.bytes());
        self.groups.build_insert(key, group, bytes, work)
    }

    pub(crate) fn restore_result(
        &self,
        plan: &Plan,
        result: &mut Relation,
        state: &mut super::RebuildBudget,
    ) -> Result<()> {
        self.check_plan(plan)?;
        for (key, group) in self.groups.iter() {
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
                (std::mem::size_of::<Row>() as u64).saturating_add(empty_group_bytes(plan)),
            )
        } else {
            metadata
        }
    }
    pub(crate) fn clone_bytes(&self) -> u64 {
        (std::mem::size_of::<Self>()
            + self
                .window
                .as_ref()
                .map_or(0, |window| std::mem::size_of_val(window.as_ref()))
            + self.group_by.len() * std::mem::size_of::<usize>()
            + self
                .bound_types
                .as_ref()
                .map_or(0, |types| std::mem::size_of_val(types.as_ref()))
            + self.outputs.len() * std::mem::size_of::<Output>()) as u64
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        // Keep the durable estimate independent of the live retained-count
        // cache. Its storage is included when staging a new aggregate root.
        self.clone_bytes()
            .saturating_sub(std::mem::size_of::<usize>() as u64)
            .saturating_add(self.groups.entries_bytes())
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
        let mut groups = PagedMap::default();
        if plan.group_by.is_empty() {
            let key = Vec::new();
            let bytes = crate::memory::row(&key).saturating_add(empty_group_bytes(plan));
            groups.build_insert(
                key,
                Group::empty(plan.outputs.len()),
                bytes,
                &mut WorkBudget::unbounded(),
            )?;
        }
        Ok(Self {
            groups,
            retained_values: 0,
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
        for (key, group) in self.groups.iter() {
            group.validate()?;
            group.reserve_output(key, plan, budget)?;
            budget.emit_reserved(&mut delta, group.output(key, plan)?, 1)?;
        }
        Relation::default()
            .apply_counted(&delta, budget)
            .map(|(result, _)| result)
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
        let mut expired = Vec::new();
        for (key, group) in self.groups.iter() {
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
            budget.reserve_bytes(crate::memory::row(key).saturating_add(128))?;
            budget.emit_reserved(&mut output, group.output(key, plan)?, -1)?;
            expired.push(key.clone());
        }
        self.groups.reserve_deletions(expired.len(), budget)?;
        for key in expired {
            let group = self
                .groups
                .remove_reserved(&key, budget)?
                .0
                .ok_or_else(|| Error::new("INVARIANT_VIOLATION", "expired group missing"))?;
            self.retained_values -= group.retained_values();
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
        budget.reserve_bytes(self.clone_bytes())?;
        let mut touched: BTreeMap<Row, (Option<Row>, Group, u64)> = BTreeMap::new();
        let mut retained_values = self.retained_values;
        for (row, weight) in delta.iter() {
            budget.charge(1)?;
            super::validate_input(row, plan, budget)?;
            let (key, key_bytes) = group_key(plan, row, budget)?;
            let group = match touched.entry(key) {
                std::collections::btree_map::Entry::Occupied(entry) => &mut entry.into_mut().1,
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let previous = self.groups.get(entry.key());
                    let (old, group) = if let Some(group) = previous {
                        group.reserve_copy(budget)?;
                        group.reserve_output(entry.key(), plan, budget)?;
                        retained_values -= group.retained_values();
                        (Some(group.output(entry.key(), plan)?), group.clone())
                    } else {
                        budget.reserve_bytes(empty_group_bytes(plan))?;
                        (None, Group::empty(plan.outputs.len()))
                    };
                    budget.reserve_bytes(96)?;
                    &mut entry.insert((old, group, key_bytes)).1
                }
            };
            update_group(group, row, *weight, plan, budget, None)?;
        }
        let mut next = self.clone();
        // A fresh or fully replaced group map can build directly in key order.
        let building = self.groups.is_empty()
            || (self.groups.len() == touched.len() && self.groups.keys().eq(touched.keys()));
        if building {
            next.groups = PagedMap::default();
        } else {
            next.groups
                .reserve_edits(touched.len(), touched.len(), budget)?;
        }
        let mut output = Delta::default();
        for (key, (old, group, key_bytes)) in touched {
            group.validate()?;
            let new = if group.rows == 0 && !plan.group_by.is_empty() {
                next.groups.remove_reserved(&key, budget)?;
                None
            } else {
                group.reserve_output(&key, plan, budget)?;
                let new = group.output(&key, plan)?;
                retained_values += group.retained_values();
                let bytes = key_bytes.saturating_add(group.bytes());
                if building {
                    next.groups.push_sorted(key, group, bytes, budget)?;
                } else {
                    next.groups.insert_reserved(key, group, bytes, budget)?;
                }
                Some(new)
            };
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
        if retained_values > budget.limits.max_groups {
            return Err(Error::new(
                "AGGREGATE_VALUE_LIMIT",
                "candidate retained distinct value limit exceeded",
            ));
        }
        next.retained_values = retained_values;
        Ok((next, output))
    }
}

fn empty_group_bytes(plan: &Plan) -> u64 {
    (std::mem::size_of::<Group>() + plan.outputs.len() * std::mem::size_of::<Cell>() + 64) as u64
}

fn update_group(
    group: &mut Group,
    row: &Row,
    weight: i128,
    plan: &Plan,
    budget: &mut WorkBudget,
    mut rebuild: Option<&mut super::RebuildBudget>,
) -> Result<()> {
    group.rows = group
        .rows
        .checked_add(weight)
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
        cell.update(*kind, value, weight, |bytes| {
            if let Some(rebuild) = rebuild.as_deref_mut() {
                rebuild.reserve(bytes)
            } else {
                budget.reserve_bytes(bytes)
            }
        })?;
    }
    Ok(())
}
