use super::*;
use crate::DataType;
use std::ops::Bound::{Excluded, Unbounded};

// Bound equijoin columns use typed equality, exclude NULL, and compare text
// byte-for-byte. A new equality rule must be represented in this identity.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct ArrangementKey<'a> {
    table: &'a str,
    schema_version: u64,
    column: usize,
    data_type: DataType,
}

impl<'a> ArrangementKey<'a> {
    pub(super) fn for_input(
        plan: &Plan,
        side: usize,
        tables: &'a BTreeMap<String, Table>,
    ) -> Option<Self> {
        let join = plan.join.as_ref()?;
        let input = &plan.inputs[side];
        let (id, table) = tables.get_key_value(&input.id)?;
        if input.schema != table.schema {
            return None;
        }
        let column = if side == 0 {
            join.left
        } else {
            join.right - input.offset
        };
        Some(Self {
            table: id,
            schema_version: table.schema_version,
            column,
            data_type: input.schema.columns()[column].data_type,
        })
    }

    pub(super) fn column(self) -> usize {
        self.column
    }
}

impl Database {
    pub(super) fn reusable_arrangements(
        &self,
        plan: &Plan,
        before: Option<&str>,
    ) -> [Option<Arrangement>; 2] {
        let mut result = [None, None];
        if plan.join.is_none() {
            return result;
        }
        let keys = [0, 1].map(|side| ArrangementKey::for_input(plan, side, &self.tables));
        let end = before.map_or(Unbounded, Excluded);
        for (_, view) in self.views.range::<str, _>((Unbounded, end)) {
            let Some((left, right)) = &view.indexes else {
                continue;
            };
            for (side, index) in [left, right].into_iter().enumerate() {
                let key = ArrangementKey::for_input(&view.plan, side, &self.tables);
                for (wanted, slot) in keys.iter().zip(&mut result) {
                    if key.is_some() && *wanted == key && slot.is_none() {
                        *slot = Some(index.clone());
                    }
                }
            }
            if result.iter().all(Option::is_some) {
                break;
            }
        }
        result
    }
}
