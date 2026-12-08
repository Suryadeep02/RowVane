use super::{Database, TableRows, window::frontier_bytes};
use crate::{
    Error, Result, Row, Value,
    bag::Delta,
    operators::{RebuildBudget, WorkBudget},
    sql::RollingPlan,
    window::RollingPhase,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Included},
};

const BUCKET_BYTES: u64 = 96;

#[derive(Clone, Debug, Default)]
pub(super) struct RollingRows {
    by_instant: BTreeMap<i64, BTreeSet<Value>>,
}

impl RollingRows {
    pub(super) fn copy_work(&self) -> u64 {
        self.by_instant
            .values()
            .fold(self.by_instant.len() as u64, |sum, keys| {
                sum.saturating_add(keys.len() as u64)
            })
    }

    pub(super) fn estimated_bytes(&self) -> u64 {
        self.by_instant
            .values()
            .fold(std::mem::size_of::<Self>() as u64, |bytes, keys| {
                keys.iter()
                    .fold(bytes.saturating_add(BUCKET_BYTES), |bytes, key| {
                        bytes.saturating_add(key_bytes(key))
                    })
            })
    }

    pub(super) fn insert(
        &mut self,
        row: &Row,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        budget: &mut WorkBudget,
    ) -> Result<bool> {
        budget.charge(1)?;
        self.insert_row(row, plan, primary, clock, |bytes| {
            budget.reserve_bytes(bytes)
        })
    }

    pub(super) fn restore(
        &mut self,
        row: &Row,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        work: &mut WorkBudget,
        state: &mut RebuildBudget,
    ) -> Result<bool> {
        work.charge(1)?;
        self.insert_row(row, plan, primary, clock, |bytes| {
            work.reserve_bytes(bytes)?;
            state.reserve(bytes)
        })
    }

    fn insert_row(
        &mut self,
        row: &Row,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        reserve: impl FnOnce(u64) -> Result<()>,
    ) -> Result<bool> {
        let instant = plan.instant(row)?;
        let phase = plan.geometry.phase(instant, clock);
        match phase {
            RollingPhase::Expired => return Ok(false),
            RollingPhase::TooFarAhead => return Err(future_limit()),
            RollingPhase::Active | RollingPhase::Future => {}
        }
        let key = &row[primary];
        let bucket_bytes = if self.by_instant.contains_key(&instant) {
            0
        } else {
            BUCKET_BYTES
        };
        reserve(key_bytes(key).saturating_add(bucket_bytes))?;
        if !self
            .by_instant
            .entry(instant)
            .or_default()
            .insert(key.clone())
        {
            return Err(inconsistent_index());
        }
        Ok(phase == RollingPhase::Active)
    }

    pub(super) fn apply(
        &mut self,
        input: &Delta,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        budget: &mut WorkBudget,
    ) -> Result<Delta> {
        budget.charge((input.len() as u64).saturating_mul(2))?;
        let mut active = Delta::default();
        for (row, &weight) in input.iter().filter(|(_, weight)| **weight < 0) {
            let instant = plan.instant(row)?;
            let phase = plan.geometry.phase(instant, clock);
            if weight != -1 || !matches!(phase, RollingPhase::Active | RollingPhase::Future) {
                return Err(inconsistent_index());
            }
            let keys = self
                .by_instant
                .get_mut(&instant)
                .ok_or_else(inconsistent_index)?;
            if !keys.remove(&row[primary]) {
                return Err(inconsistent_index());
            }
            if keys.is_empty() {
                self.by_instant.remove(&instant);
            }
            if phase == RollingPhase::Active {
                budget.emit_clone(&mut active, row, -1)?;
            }
        }
        for (row, &weight) in input.iter().filter(|(_, weight)| **weight > 0) {
            if weight != 1 {
                return Err(inconsistent_index());
            }
            if self.insert(row, plan, primary, clock, budget)? {
                budget.emit_clone(&mut active, row, 1)?;
            }
        }
        Ok(active)
    }

    pub(super) fn advance(
        &mut self,
        previous: i64,
        clock: i64,
        plan: RollingPlan,
        rows: &TableRows,
        budget: &mut WorkBudget,
    ) -> Result<Delta> {
        let mut active = Delta::default();
        let boundary = plan.geometry.lower_boundary(clock);
        while let Some((&instant, keys)) = self.by_instant.first_key_value() {
            if i128::from(instant) > boundary {
                break;
            }
            budget.charge(1 + keys.len() as u64)?;
            if instant <= previous {
                for key in keys {
                    let row = rows.get(key).ok_or_else(inconsistent_index)?;
                    budget.emit_clone(&mut active, row, -1)?;
                }
            }
            self.by_instant.pop_first();
        }
        for (_, keys) in self.by_instant.range((Excluded(previous), Included(clock))) {
            budget.charge(1 + keys.len() as u64)?;
            for key in keys {
                let row = rows.get(key).ok_or_else(inconsistent_index)?;
                budget.emit_clone(&mut active, row, 1)?;
            }
        }
        Ok(active)
    }
}

impl Database {
    pub(crate) fn rolling_clock_for(&self, table: &str) -> Option<i64> {
        self.rolling_clocks.get(table).copied()
    }

    pub(crate) fn require_rolling_clock(&self, plan: &crate::sql::Plan) -> Result<()> {
        if plan.rolling.is_some() && self.rolling_clock_for(&plan.inputs[0].id).is_none() {
            return Err(clock_required());
        }
        Ok(())
    }

    pub(super) fn advance_rolling_clock(
        &mut self,
        table: &str,
        time: i64,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        match self.rolling_clocks.get_mut(table) {
            Some(previous) if time < *previous => return Err(clock_regression()),
            Some(previous) if time == *previous => return Ok(()),
            Some(previous) => {
                let rows = &self.tables[table].rows;
                budget.charge(self.views.len() as u64)?;
                for (id, view) in self
                    .views
                    .iter_mut()
                    .filter(|(_, view)| view.plan.inputs[0].id == table)
                {
                    if let Some(plan) = view.plan.rolling.as_deref().copied() {
                        let index = view.rolling.as_mut().ok_or_else(inconsistent_index)?;
                        let active = index.advance(*previous, time, plan, rows, budget)?;
                        if !active.is_empty() {
                            view.apply_view_input(id, &active, budget, None)?;
                        }
                    }
                }
                *previous = time;
            }
            None => {
                budget.reserve_bytes(frontier_bytes(table))?;
                self.rolling_clocks.insert(table.into(), time);
            }
        }
        Ok(())
    }
}

impl RollingPlan {
    pub(super) fn instant(self, row: &Row) -> Result<i64> {
        let Some(Value::TimestampUtc(Some(instant))) = row.get(self.input_column) else {
            return Err(Error::new(
                "INVALID_WINDOW",
                "rolling window needs a non-null UTC timestamp",
            ));
        };
        Ok(*instant)
    }

    pub(crate) fn validate_change(
        self,
        before: Option<&Row>,
        after: Option<&Row>,
        clock: i64,
        exact_clock: bool,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        let changed = before != after;
        for row in before.into_iter().chain(after) {
            budget.charge(1)?;
            match self.geometry.phase(self.instant(row)?, clock) {
                RollingPhase::Expired if exact_clock && changed => {
                    return Err(Error::new(
                        "WINDOW_EXPIRED",
                        "change touches a row outside the rolling interval",
                    ));
                }
                RollingPhase::TooFarAhead => return Err(future_limit()),
                _ => {}
            }
        }
        Ok(())
    }
}

fn key_bytes(key: &Value) -> u64 {
    crate::memory::value(key).saturating_add(64)
}

pub(super) fn future_limit() -> Error {
    Error::new(
        "WINDOW_FUTURE_LIMIT",
        "timestamp exceeds the rolling future limit",
    )
}

pub(super) fn clock_required() -> Error {
    Error::new(
        "ROLLING_CLOCK_REQUIRED",
        "advance the source clock before using a rolling window",
    )
}

pub(super) fn clock_regression() -> Error {
    Error::new(
        "ROLLING_CLOCK_REGRESSION",
        "rolling clock cannot move backwards",
    )
}

fn inconsistent_index() -> Error {
    Error::new(
        "INVARIANT_VIOLATION",
        "rolling index disagrees with source rows",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Column, DataType, Identifier, Schema,
        database::{Batch, Mutation},
        limits::Limits,
        window::RollingWindow,
    };

    fn plan() -> RollingPlan {
        RollingPlan {
            input_column: 1,
            geometry: RollingWindow::new(10, 40).unwrap(),
        }
    }

    fn row(key: i64, instant: i64, amount: Option<i64>) -> Row {
        vec![
            Value::Int64(Some(key)),
            Value::TimestampUtc(Some(instant)),
            Value::Int64(amount),
        ]
    }

    #[test]
    fn correction_and_leap_emit_only_rows_crossing_live_membership() {
        let plan = plan();
        let mut index = RollingRows::default();
        let mut budget = WorkBudget::new(&Limits::default());
        let before = row(1, 10, None);
        let after = row(1, 10, Some(4));
        let skipped = row(2, 11, None);
        let live = row(3, 20, None);
        let future = row(4, 22, Some(5));
        let mut base = TableRows::default();
        for value in [&before, &skipped, &live, &future] {
            index.insert(value, plan, 0, 10, &mut budget).unwrap();
            base.insert(value[0].clone(), value.clone(), &mut budget)
                .unwrap();
        }
        let mut correction = Delta::default();
        correction.add(before, -1).unwrap();
        correction.add(after.clone(), 1).unwrap();
        assert_eq!(
            index.apply(&correction, plan, 0, 10, &mut budget).unwrap(),
            correction
        );
        base.insert(after[0].clone(), after.clone(), &mut budget)
            .unwrap();
        let mut expected = Delta::default();
        expected.add(after, -1).unwrap();
        expected.add(live, 1).unwrap();
        assert_eq!(
            index.advance(10, 21, plan, &base, &mut budget).unwrap(),
            expected
        );
        let mut expected = Delta::default();
        expected.add(future, 1).unwrap();
        assert_eq!(
            index.advance(21, 22, plan, &base, &mut budget).unwrap(),
            expected
        );
        assert_eq!(index.by_instant.len(), 2);
    }

    #[test]
    fn loaded_rows_before_the_interval_leave_no_index_entry() {
        let mut index = RollingRows::default();
        let mut budget = WorkBudget::new(&Limits::default());
        let plan = plan();
        assert!(
            !index
                .insert(&row(1, 0, None), plan, 0, 10, &mut budget)
                .unwrap()
        );
        assert!(
            index
                .insert(&row(2, 1, None), plan, 0, 10, &mut budget)
                .unwrap()
        );
        assert!(
            !index
                .insert(&row(3, 50, None), plan, 0, 10, &mut budget)
                .unwrap()
        );
        assert_eq!(
            index
                .insert(&row(4, 51, None), plan, 0, 10, &mut budget)
                .unwrap_err()
                .code,
            "WINDOW_FUTURE_LIMIT"
        );
        assert_eq!(index.by_instant.len(), 2);
    }

    #[test]
    fn an_unchanged_rolling_interval_shares_hidden_aggregate_groups() {
        const TABLE: &str = "77440000-0000-4000-8000-000000000008";
        const VIEW: &str = "77440000-0000-4000-8000-000000000009";
        let limits = Limits::default();
        let mut database = Database::new(limits.clone());
        let ident = |name| Identifier::new(name, false).unwrap();
        let schema = Schema::new(
            vec![
                Column {
                    name: ident("id"),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                Column {
                    name: ident("occurred"),
                    data_type: DataType::TimestampUtc,
                    nullable: false,
                },
                Column {
                    name: ident("amount"),
                    data_type: DataType::Int64,
                    nullable: true,
                },
            ],
            0,
        )
        .unwrap();
        database
            .create_table(TABLE, ident("facts"), schema)
            .unwrap();
        let initial_clock = database
            .prepare_source_clock(TABLE, 10, &limits, false)
            .unwrap();
        database.publish(initial_clock).unwrap();
        database
            .register_view(
                VIEW,
                ident("groups"),
                "SELECT COUNT(*) AS n FROM facts WHERE ROLLING_LAST(occurred, 10, 3) GROUP BY id",
            )
            .unwrap();
        let batch = Batch {
            expected_commit: None,
            operations: (0..20)
                .map(|key| Mutation::Insert {
                    table_id: TABLE.into(),
                    row: row(key, 10, None),
                })
                .collect(),
        };
        let prepared = database.prepare(&batch).unwrap();
        database.publish(prepared).unwrap();
        let before = database.snapshot(VIEW).unwrap();
        assert_eq!(
            before.result.rows(),
            &BTreeMap::from([(vec![Value::Int128(Some(1))], 20)])
        );
        let restricted = Limits {
            max_work: 21,
            ..limits
        };
        assert_eq!(
            database
                .prepare_source_clock(TABLE, 11, &restricted, false)
                .unwrap_err()
                .code,
            "WORK_LIMIT"
        );
        assert_eq!(database.rolling_clock_for(TABLE), Some(10));
        assert_eq!(database.snapshot(VIEW).unwrap(), before);
    }
}
