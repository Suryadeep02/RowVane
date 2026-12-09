use super::{Database, View};
use crate::{
    Column, Error, Identifier, Result,
    bag::Relation,
    limits::Limits,
    operators::WorkBudget,
    sql::{JoinKind, Plan},
};

const MAX_INPUT_ROWS: usize = 2_000;
const MAX_CANDIDATES: usize = 10_000;
const MAX_WORK: u64 = 200_000;
const MAX_STAGED_BYTES: u64 = 16 * 1_048_576;

pub struct QueryPreview {
    pub columns: Vec<Column>,
    pub result: Relation,
}

impl Database {
    pub(crate) fn materialize_query_preview(&self, plan: Plan) -> Result<QueryPreview> {
        let left = self.table_row_count(&plan.inputs[0].id)?;
        let right = plan
            .inputs
            .get(1)
            .map(|input| self.table_row_count(&input.id))
            .transpose()?;
        let candidates = match &plan.join {
            Some(join) if join.kind == JoinKind::Left => {
                left.saturating_mul(right.unwrap_or(0).max(1))
            }
            Some(_) => left.saturating_mul(right.unwrap_or(0)),
            None => left,
        };
        if left.saturating_add(right.unwrap_or(0)) > MAX_INPUT_ROWS || candidates > MAX_CANDIDATES {
            return Err(Error::new(
                "QUERY_PREVIEW_LIMIT",
                "query inputs or candidate rows exceed the preview limit",
            ));
        }
        let mut budget = WorkBudget::new(&Limits {
            max_work: self.limits.max_work.min(MAX_WORK),
            max_staged_bytes: self.limits.max_staged_bytes.min(MAX_STAGED_BYTES),
            max_delta_rows: self.limits.max_delta_rows.min(MAX_CANDIDATES),
            max_groups: self.limits.max_groups.min(MAX_CANDIDATES),
            ..self.limits.clone()
        });
        budget.charge((plan.outputs.len() + plan.group_by.len() + plan.inputs.len()) as u64)?;
        budget.reserve_bytes(crate::memory::plan(&plan) + std::mem::size_of::<View>() as u64)?;

        let mut transient = View {
            name: Identifier::new("preview", false)?,
            sql: String::new(),
            original_sql: None,
            generation: 1,
            plan,
            result: Relation::default(),
            aggregate: None,
            indexes: None,
            rolling: None,
            registration_receipt: None,
        };
        transient.initialize_state(&mut budget)?;
        self.materialize_view("", &mut transient, &mut budget, None)?;
        Ok(QueryPreview {
            columns: transient.plan.output_schema,
            result: transient.result,
        })
    }
}
