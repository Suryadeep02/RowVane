use super::{Database, TableRows, window::frontier_bytes};
use crate::{
    Error, Result, Row, Value,
    bag::Delta,
    operators::{RebuildBudget, WorkBudget},
    paged_map::PagedMap,
    sql::RollingPlan,
    window::RollingPhase,
};
// A missing primary key serves as a range boundary before every member
// at its instant. Only keys with an actual primary key enter the index.
type MemberKey = (i64, Option<Value>);

#[derive(Clone, Debug, Default)]
pub(super) struct RollingRows {
    members: PagedMap<MemberKey, ()>,
}

impl RollingRows {
    pub(super) fn estimated_bytes(&self) -> u64 {
        (std::mem::size_of::<Self>() as u64).saturating_add(self.members.entries_bytes())
    }

    pub(super) fn insert(
        &mut self,
        row: &Row,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        budget: &mut WorkBudget,
    ) -> Result<bool> {
        self.build(row, plan, primary, clock, budget, None)
    }

    pub(super) fn restore(
        &mut self,
        row: &Row,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        budget: &mut WorkBudget,
        state: &mut RebuildBudget,
    ) -> Result<bool> {
        self.build(row, plan, primary, clock, budget, Some(state))
    }

    fn build(
        &mut self,
        row: &Row,
        plan: RollingPlan,
        primary: usize,
        clock: i64,
        budget: &mut WorkBudget,
        state: Option<&mut RebuildBudget>,
    ) -> Result<bool> {
        let Some((member, active, bytes)) = prepare_member(row, plan, primary, clock, budget)?
        else {
            return Ok(false);
        };
        if self.members.contains_key(&member) {
            return Err(inconsistent_index());
        }
        if let Some(state) = state {
            state.reserve(bytes)?;
        }
        // Initial materialization and reconstruction own their leaves.
        // The entry reservation already covers building their index slots.
        self.members.insert_reserved(member, (), bytes, budget)?;
        Ok(active)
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
        self.members
            .reserve_edits(input.len(), input.len(), budget)?;
        let mut active = Delta::default();
        for (row, &weight) in input.iter().filter(|(_, weight)| **weight < 0) {
            if weight != -1 {
                return Err(inconsistent_index());
            }
            let (member, was_active, _) = prepare_member(row, plan, primary, clock, budget)?
                .ok_or_else(inconsistent_index)?;
            if self.members.remove_reserved(&member, budget)?.0.is_none() {
                return Err(inconsistent_index());
            }
            if was_active {
                budget.emit_clone(&mut active, row, -1)?;
            }
        }
        for (row, &weight) in input.iter().filter(|(_, weight)| **weight > 0) {
            if weight != 1 {
                return Err(inconsistent_index());
            }
            let Some((member, is_active, bytes)) =
                prepare_member(row, plan, primary, clock, budget)?
            else {
                continue;
            };
            if self.members.contains_key(&member) {
                return Err(inconsistent_index());
            }
            self.members.insert_reserved(member, (), bytes, budget)?;
            if is_active {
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
        let mut expired = 0;
        let boundary = plan.geometry.lower_boundary(clock);
        for ((instant, key), _) in self.members.iter() {
            budget.charge(1)?;
            if i128::from(*instant) > boundary {
                break;
            }
            let key = key.as_ref().ok_or_else(inconsistent_index)?;
            if *instant <= previous {
                let row = rows.get(key).ok_or_else(inconsistent_index)?;
                budget.emit_clone(&mut active, row, -1)?;
            }
            expired += 1;
        }
        self.members.remove_prefix(expired, budget)?;
        if let Some(after_previous) = previous.checked_add(1) {
            let since = (after_previous, None);
            let until = clock.checked_add(1).map(|until| (until, None));
            for ((_, key), _) in self.members.range(&since, until.as_ref()) {
                budget.charge(1)?;
                let key = key.as_ref().ok_or_else(inconsistent_index)?;
                let row = rows.get(key).ok_or_else(inconsistent_index)?;
                budget.emit_clone(&mut active, row, 1)?;
            }
        }
        Ok(active)
    }
}

fn prepare_member(
    row: &Row,
    plan: RollingPlan,
    primary: usize,
    clock: i64,
    budget: &mut WorkBudget,
) -> Result<Option<(MemberKey, bool, u64)>> {
    budget.charge(1)?;
    let instant = plan.instant(row)?;
    let is_active = match plan.geometry.phase(instant, clock) {
        RollingPhase::Expired => return Ok(None),
        RollingPhase::TooFarAhead => return Err(future_limit()),
        RollingPhase::Active => true,
        RollingPhase::Future => false,
    };
    let key = &row[primary];
    let bytes = key_bytes(key);
    budget.reserve_bytes(bytes)?;
    Ok(Some(((instant, Some(key.clone())), is_active, bytes)))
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
        mut report: Option<super::ReportImpactCheck<'_>>,
    ) -> Result<()> {
        if let Some(check) = &report {
            let plan = self.view_plan(check.target.view_id)?;
            if plan.rolling.is_none() || plan.inputs[0].id != table {
                return Err(Error::new(
                    "ROLLING_REPORT_MISMATCH",
                    "the selected report does not use this source's rolling clock",
                ));
            }
        }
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
                            let output = view.apply_view_input(id, &active, budget, None)?;
                            if let Some(check) = &mut report
                                && check.target.view_id == id
                            {
                                *check.summary = super::ReportImpact::from_delta(&output, budget)?;
                            }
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
    use std::collections::BTreeMap;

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
        assert_eq!(index.members.len(), 2);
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
        assert_eq!(index.members.len(), 2);
    }

    #[test]
    fn activation_handles_the_last_representable_instant() {
        let plan = plan();
        let mut work = WorkBudget::new(&Limits::default());
        let mut index = RollingRows::default();
        let mut table = TableRows::default();
        let previous = i64::MAX - 2;
        let current = row(1, previous, Some(3));
        let arriving = row(2, i64::MAX, None);
        for row in [&current, &arriving] {
            table
                .build_insert(row[0].clone(), row.clone(), &mut work)
                .unwrap();
            index.insert(row, plan, 0, previous, &mut work).unwrap();
        }
        let expected = {
            let mut delta = Delta::default();
            delta.add(arriving, 1).unwrap();
            delta
        };
        assert_eq!(
            index
                .advance(previous, i64::MAX, plan, &table, &mut work)
                .unwrap(),
            expected
        );
        assert!(
            index
                .advance(i64::MAX, i64::MAX, plan, &table, &mut work)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_clock_jump_can_trim_several_leaves_and_keep_the_pinned_membership() {
        let plan = plan();
        let mut work = WorkBudget::new(&Limits::default());
        let mut index = RollingRows::default();
        let mut table = TableRows::default();
        for key in 0..291 {
            let instant = if key < 161 { 10 } else { 12 };
            let value = row(key, instant, None);
            table
                .build_insert(value[0].clone(), value.clone(), &mut work)
                .unwrap();
            index.insert(&value, plan, 0, 10, &mut work).unwrap();
        }
        let pinned = index.clone();
        let changed = index.advance(10, 20, plan, &table, &mut work).unwrap();
        assert_eq!(changed.len(), 291);
        assert_eq!(
            changed.iter().filter(|(_, weight)| **weight == -1).count(),
            161
        );
        assert_eq!(pinned.members.len(), 291);
        assert_eq!(index.members.len(), 130);
        assert!(index.members.keys().all(|(instant, _)| *instant == 12));
    }

    #[test]
    fn an_unchanged_rolling_interval_shares_its_index_and_hidden_groups() {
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
            .prepare_source_clock(TABLE, 10, &limits, false, None)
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
            max_work: 8,
            ..limits
        };
        let candidate = database
            .prepare_source_clock(TABLE, 11, &restricted, false, None)
            .unwrap();
        assert_eq!(database.rolling_clock_for(TABLE), Some(10));
        assert_eq!(database.snapshot(VIEW).unwrap(), before);
        assert_eq!(
            database
                .publish(candidate)
                .unwrap()
                .staged_result_rows_copied,
            0
        );
        assert_eq!(database.rolling_clock_for(TABLE), Some(11));
        assert_eq!(database.snapshot(VIEW).unwrap().result, before.result);
    }
}
