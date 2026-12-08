use super::{Database, NormalizedChange, View};
use crate::{Error, Result, Row, operators::WorkBudget, window::WindowPhase};

pub(super) fn frontier_bytes(table: &str) -> u64 {
    table.len() as u64 + 96
}

pub(super) enum SourceAdvance<'a> {
    Watermark {
        table: &'a str,
        watermark: i64,
        retire_rows: bool,
    },
    Rolling {
        table: &'a str,
        time: i64,
    },
}

impl Database {
    pub(crate) fn has_view_on(&self, table: &str) -> bool {
        self.views
            .values()
            .any(|view| view.plan.inputs.iter().any(|input| input.id == table))
    }

    pub(crate) fn has_unwindowed_view_on(&self, table: &str) -> bool {
        self.views.values().any(|view| {
            view.plan.window.is_none() && view.plan.inputs.iter().any(|input| input.id == table)
        })
    }

    pub(crate) fn windows_on<'a>(
        &'a self,
        table: &'a str,
    ) -> impl Iterator<Item = &'a crate::sql::WindowPlan> + 'a {
        self.views
            .values()
            .filter(move |view| view.plan.inputs[0].id == table)
            .filter_map(|view| view.plan.window.as_deref())
    }
    pub(crate) fn has_window_views(&self) -> bool {
        self.views
            .values()
            .any(|view| view.plan.window.is_some() || view.plan.rolling.is_some())
    }

    pub(crate) fn has_window_on(&self, table: &str) -> bool {
        self.views.values().any(|view| {
            (view.plan.window.is_some() || view.plan.rolling.is_some())
                && view.plan.inputs[0].id == table
        })
    }

    pub(crate) fn validate_window_change(
        &self,
        table: &str,
        before: Option<&Row>,
        after: Option<&Row>,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        if before == after {
            return Ok(());
        }
        let watermark = self.window_frontiers.get(table).copied();
        budget.charge(self.views.len() as u64)?;
        for view in self
            .views
            .values()
            .filter(|view| view.plan.inputs[0].id == table)
        {
            if let Some(window) = view.plan.window.as_deref() {
                for row in before.into_iter().chain(after) {
                    budget.charge(1)?;
                    if window.geometry.phase(window.bounds(row)?, watermark) != WindowPhase::Open {
                        return Err(Error::new(
                            "WINDOW_FINAL",
                            "change touches a finalized event-time window",
                        ));
                    }
                }
            }
            if let Some(rolling) = view.plan.rolling.as_deref() {
                let clock = self
                    .rolling_clock_for(table)
                    .ok_or_else(super::rolling::clock_required)?;
                rolling.validate_change(before, after, clock, true, budget)?;
            }
        }
        Ok(())
    }

    pub(super) fn advance_window_frontier(
        &mut self,
        table: &str,
        watermark: i64,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        match self.window_frontiers.get(table) {
            Some(previous) if *previous == watermark => return Ok(()),
            Some(previous) if *previous > watermark => {
                return Err(Error::new(
                    "WATERMARK_REGRESSION",
                    "table watermark cannot move backwards",
                ));
            }
            Some(_) => {}
            None => budget.reserve_bytes(frontier_bytes(table))?,
        }
        budget.charge(self.views.len() as u64)?;
        for view in self
            .views
            .values_mut()
            .filter(|view| view.plan.inputs[0].id == table)
        {
            view.expire_windows(watermark, budget)?;
        }
        if let Some(previous) = self.window_frontiers.get_mut(table) {
            *previous = watermark;
        } else {
            self.window_frontiers.insert(table.into(), watermark);
        }
        Ok(())
    }

    pub(super) fn retire_window_rows(
        &mut self,
        table_id: &str,
        watermark: i64,
        changes: &mut Vec<NormalizedChange>,
        budget: &mut WorkBudget,
    ) -> Result<usize> {
        let mut windows = Vec::new();
        for view in self
            .views
            .values()
            .filter(|view| view.plan.inputs.iter().any(|input| input.id == table_id))
        {
            let window = view.plan.window.as_deref().ok_or_else(|| {
                Error::new("INVALID_PLAN", "retained source has an incompatible view")
            })?;
            budget.reserve_bytes(std::mem::size_of::<&crate::sql::WindowPlan>() as u64 * 2)?;
            windows.push(window);
        }
        if windows.is_empty() {
            return Ok(0);
        }
        let table = self
            .tables
            .get_mut(table_id)
            .ok_or_else(|| Error::new("UNKNOWN_TABLE", "retained source table is missing"))?;
        let mut retired = Vec::new();
        for (key, row) in table.rows.iter() {
            budget.charge(1)?;
            let mut expired = true;
            for window in &windows {
                budget.charge(1)?;
                if window.geometry.phase(window.bounds(row)?, Some(watermark))
                    != WindowPhase::Expired
                {
                    expired = false;
                    break;
                }
            }
            if expired {
                if retired.len() == budget.limits.max_delta_rows {
                    return Err(Error::new(
                        "DELTA_LIMIT",
                        "source retirement exceeds the staged row limit",
                    ));
                }
                budget.reserve_bytes(
                    crate::memory::value(key)
                        .saturating_add(table_id.len() as u64)
                        .saturating_add(2 * std::mem::size_of::<NormalizedChange>() as u64),
                )?;
                retired.push(key.clone());
            }
        }
        table.rows.reserve_deletions(retired.len(), budget)?;
        changes.reserve_exact(retired.len());
        let mut copied = 0;
        for key in retired {
            budget.charge(1)?;
            let (before, page_rows) = table.rows.remove_reserved(&key, budget)?;
            copied += page_rows;
            let before = before
                .ok_or_else(|| Error::new("INVARIANT_VIOLATION", "retired row is missing"))?;
            budget.reserve_bytes(crate::memory::row(&before))?;
            changes.push(NormalizedChange {
                table_id: table_id.into(),
                key,
                before: Some(std::sync::Arc::unwrap_or_clone(before)),
                after: None,
            });
        }
        Ok(copied)
    }
}

impl View {
    fn expire_windows(&mut self, watermark: i64, budget: &mut WorkBudget) -> Result<()> {
        if self.plan.window.is_none() {
            return Ok(());
        }
        let state = self
            .aggregate
            .as_mut()
            .ok_or_else(|| Error::new("INVALID_PLAN", "window view requires grouped state"))?;
        let output = state.expire_windows(&self.plan, watermark, budget)?;
        if !output.is_empty() {
            budget.charge(self.result.rows().len() as u64)?;
            budget.reserve_bytes(crate::memory::relation(&self.result))?;
            self.result = self.result.apply(&output)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        Column, DataType, Identifier, Schema, Value,
        database::{Batch, Database, Mutation},
        limits::Limits,
    };

    #[test]
    fn bulk_expiration_reserves_work_for_each_output_and_rolls_back_on_refusal() {
        let limits = Limits::default();
        let mut db = Database::new(limits.clone());
        let table = "34120000-0000-4000-8000-000000000001";
        let view = "34120000-0000-4000-8000-000000000002";
        let id = |name| Identifier::new(name, false).unwrap();
        db.create_table(
            table,
            id("events"),
            Schema::new(
                vec![
                    Column {
                        name: id("id"),
                        data_type: DataType::Int64,
                        nullable: false,
                    },
                    Column {
                        name: id("occurred"),
                        data_type: DataType::TimestampUtc,
                        nullable: false,
                    },
                ],
                0,
            )
            .unwrap(),
        )
        .unwrap();
        let key = "TUMBLE_START(occurred, 10, 0, 0, 0)";
        let counts = (0..8)
            .map(|index| format!("COUNT(*) AS count_{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        db.register_view(
            view,
            id("windows"),
            &format!("SELECT {key} AS bucket, {counts} FROM events GROUP BY {key}"),
        )
        .unwrap();
        db.apply_batch(&Batch {
            expected_commit: None,
            operations: [1, 11]
                .into_iter()
                .map(|instant| Mutation::Insert {
                    table_id: table.into(),
                    row: vec![
                        Value::Int64(Some(instant)),
                        Value::TimestampUtc(Some(instant)),
                    ],
                })
                .collect(),
        })
        .unwrap();
        let before = db.snapshot(view).unwrap();
        let no_expiry = db
            .prepare_source_watermark(table, Some(0), false, &limits, false)
            .unwrap()
            .receipt()
            .work_units;
        let expiry = db
            .prepare_source_watermark(table, Some(20), false, &limits, false)
            .unwrap();
        let required = expiry.receipt().work_units;
        assert!(
            required >= no_expiry + 2 * 9,
            "expiry used only {} extra units",
            required - no_expiry
        );
        let restricted = Limits {
            max_work: required - 1,
            ..limits
        };
        assert_eq!(
            db.prepare_source_watermark(table, Some(20), false, &restricted, false)
                .unwrap_err()
                .code,
            "WORK_LIMIT"
        );
        assert_eq!(db.snapshot(view).unwrap(), before);
        db.publish(expiry).unwrap();
        assert!(db.snapshot(view).unwrap().result.rows().is_empty());
        assert_eq!(db.table_rows(table).unwrap().len(), 2);
    }
}
