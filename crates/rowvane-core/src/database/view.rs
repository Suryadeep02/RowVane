use super::*;
use crate::{
    bag::Delta,
    operators::{WorkBudget, filter, join_delta, project},
};

impl View {
    pub(super) fn maintain(
        &mut self,
        deltas: &BTreeMap<String, Delta>,
        budget: &mut WorkBudget,
    ) -> Result<()> {
        let empty = Delta::default();
        let dl = deltas.get(&self.plan.inputs[0].id).unwrap_or(&empty);
        let input = if let Some(join) = &self.plan.join {
            let dr = deltas.get(&self.plan.inputs[1].id).unwrap_or(&empty);
            let (left, right) = self
                .indexes
                .as_ref()
                .ok_or_else(|| Error::new("INVALID_PLAN", "join arrangements missing"))?;
            let joined = join_delta(left, right, dl, dr, join, budget)?;
            let left_new = if dl.is_empty() {
                None
            } else {
                Some(left.apply(dl, budget)?)
            };
            let right_new = if dr.is_empty() {
                None
            } else {
                Some(right.apply(dr, budget)?)
            };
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
        } else {
            budget.reserve_delta(dl)?;
            dl.clone()
        };
        let output = if let Some(state) = &self.aggregate {
            let filtered = filter(&input, &self.plan, budget)?;
            let (next, output) = state.apply(&filtered, &self.plan, budget)?;
            self.aggregate = Some(next);
            output
        } else {
            project(&input, &self.plan, budget)?
        };
        budget.charge(self.result.rows().len() as u64)?;
        budget.reserve_bytes(crate::memory::relation(&self.result))?;
        budget.reserve_delta(&output)?;
        self.result = self.result.apply(&output)?;
        Ok(())
    }
}
