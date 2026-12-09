use super::recorded_trace::TraceBuilder;
use super::*;
use crate::{
    bag::Delta,
    operators::{JoinProbe, WorkBudget, filter, join_delta_observed, left_join_delta, project},
    sql::JoinKind,
};

impl View {
    pub(super) fn registration_sql(&self) -> Option<&str> {
        self.registration_receipt
            .as_ref()
            .map(|_| self.original_sql.as_deref().unwrap_or(&self.sql))
    }

    pub(super) fn maintain(
        &mut self,
        view_id: &str,
        deltas: &BTreeMap<String, Delta>,
        rolling_clock: Option<i64>,
        budget: &mut WorkBudget,
        mut trace: Option<&mut TraceBuilder>,
        mut update: impl FnMut(usize, &Arrangement, &Delta, &mut WorkBudget) -> Result<Arrangement>,
    ) -> Result<Delta> {
        let empty = Delta::default();
        let dl = deltas.get(&self.plan.inputs[0].id).unwrap_or(&empty);
        let input = if let Some(join) = &self.plan.join {
            let dr = deltas.get(&self.plan.inputs[1].id).unwrap_or(&empty);
            let (left, right) = self
                .indexes
                .as_ref()
                .ok_or_else(|| Error::new("INVALID_PLAN", "join arrangements missing"))?;
            let capturing = trace.is_some();
            let mut observe = |probe: JoinProbe<'_>| {
                if let Some(trace) = trace.as_deref_mut() {
                    trace.probe(view_id, probe);
                }
            };
            let mut observed = capturing.then_some(&mut observe as &mut dyn FnMut(JoinProbe<'_>));
            let joined = if join.kind == JoinKind::Inner {
                Some(join_delta_observed(
                    left,
                    right,
                    dl,
                    dr,
                    join,
                    budget,
                    observed.take(),
                )?)
            } else {
                None
            };
            let left_new = if dl.is_empty() {
                None
            } else {
                Some(update(0, left, dl, budget)?)
            };
            let right_new = if dr.is_empty() {
                None
            } else {
                Some(update(1, right, dr, budget)?)
            };
            let joined = if let Some(inner) = joined {
                inner
            } else {
                left_join_delta(
                    (left, right),
                    (
                        left_new.as_ref().unwrap_or(left),
                        right_new.as_ref().unwrap_or(right),
                    ),
                    (dl, dr),
                    self.plan.inputs[1].schema.columns(),
                    budget,
                    observed,
                )?
            };
            if let Some(trace) = trace.as_deref_mut() {
                trace.delta(view_id, "join", &joined);
            }
            let indexes = self
                .indexes
                .as_mut()
                .ok_or_else(|| Error::new("INVALID_PLAN", "join arrangements missing"))?;
            if let Some(left) = left_new {
                indexes.0 = left;
            }
            if let Some(right) = right_new {
                indexes.1 = right;
            }
            joined
        } else if let Some(plan) = self.plan.rolling.as_deref().copied() {
            let index = self
                .rolling
                .as_mut()
                .ok_or_else(|| Error::new("INVALID_PLAN", "rolling index missing"))?;
            let clock = rolling_clock.ok_or_else(super::rolling::clock_required)?;
            index.apply(
                dl,
                plan,
                self.plan.inputs[0].schema.primary_key(),
                clock,
                budget,
            )?
        } else {
            budget.reserve_delta(dl)?;
            dl.clone()
        };
        self.apply_view_input(view_id, &input, budget, trace)
    }

    pub(super) fn apply_view_input(
        &mut self,
        view_id: &str,
        input: &Delta,
        budget: &mut WorkBudget,
        mut trace: Option<&mut TraceBuilder>,
    ) -> Result<Delta> {
        let output = if let Some(state) = &self.aggregate {
            let filtered = filter(input, &self.plan, budget)?;
            if let Some(trace) = trace.as_deref_mut() {
                trace.delta(view_id, "filter", &filtered);
            }
            let (next, output) = state.apply(&filtered, &self.plan, budget)?;
            self.aggregate = Some(next);
            output
        } else {
            project(input, &self.plan, budget)?
        };
        if let Some(trace) = trace {
            trace.delta(
                view_id,
                if self.aggregate.is_some() {
                    "aggregate"
                } else {
                    "project"
                },
                &output,
            );
        }
        let (result, copied) = self.result.apply_counted(&output, budget)?;
        budget.result_rows_copied += copied;
        self.result = result;
        Ok(output)
    }
}
