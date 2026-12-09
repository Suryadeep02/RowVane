use crate::{Error, Result, bag::Delta, operators::WorkBudget};

#[derive(Clone, Copy)]
pub struct ReportImpactTarget<'a> {
    pub view_id: &'a str,
    pub generation: u64,
}

pub(crate) struct ReportImpactCheck<'a> {
    pub target: ReportImpactTarget<'a>,
    pub summary: &'a mut ReportImpact,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReportImpact {
    pub changed_distinct_rows: u64,
    pub added_multiplicity: u128,
    pub removed_multiplicity: u128,
}

impl ReportImpact {
    pub(super) fn from_delta(delta: &Delta, budget: &mut WorkBudget) -> Result<Self> {
        let mut impact = Self {
            changed_distinct_rows: delta.len() as u64,
            ..Self::default()
        };
        budget.charge(impact.changed_distinct_rows)?;
        for (_, weight) in delta.iter() {
            let total = if *weight < 0 {
                &mut impact.removed_multiplicity
            } else {
                &mut impact.added_multiplicity
            };
            *total = total.checked_add(weight.unsigned_abs()).ok_or_else(|| {
                Error::new("NUMERIC_OVERFLOW", "report impact multiplicity overflow")
            })?;
        }
        Ok(impact)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Column, DataType, Identifier, Schema, Value,
        database::{Batch, Database, Mutation},
        limits::Limits,
    };

    #[test]
    fn a_small_correction_counts_only_the_changed_result_and_charges_work() {
        let limits = Limits::default();
        let mut database = Database::new(limits.clone());
        let name = |text| Identifier::new(text, false).unwrap();
        let table = "8549d6a3-abf9-4bc9-956d-f00000000001";
        let view = "8549d6a3-abf9-4bc9-956d-f00000000002";
        let schema = Schema::new(
            vec![
                Column {
                    name: name("id"),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                Column {
                    name: name("note"),
                    data_type: DataType::Text,
                    nullable: true,
                },
            ],
            0,
        )
        .unwrap();
        database.create_table(table, name("items"), schema).unwrap();
        database
            .register_view(view, name("notes"), "SELECT note FROM items")
            .unwrap();
        for start in [0, 1_000, 2_000] {
            database
                .apply_batch(&Batch {
                    expected_commit: None,
                    operations: (start..start + 1_000)
                        .map(|id| Mutation::Insert {
                            table_id: table.to_owned(),
                            row: vec![
                                Value::Int64(Some(id)),
                                if id < 2 {
                                    Value::Text(None)
                                } else {
                                    Value::Text(Some(format!("note-{id}")))
                                },
                            ],
                        })
                        .collect(),
                })
                .unwrap();
        }
        let tag = vec![Value::Text(Some("note-2".into()))];
        let null = vec![Value::Text(None)];
        let before = database.snapshot_ref(view).unwrap();
        let commit = before.commit;
        assert_eq!(before.result.rows().len(), 2_999);
        assert_eq!(
            (before.result.rows()[&null], before.result.rows()[&tag]),
            (2, 1)
        );
        let correction = Batch {
            expected_commit: Some(commit),
            operations: vec![Mutation::Upsert {
                table_id: table.to_owned(),
                row: vec![Value::Int64(Some(1)), tag[0].clone()],
            }],
        };
        let ordinary = database.prepare(&correction).unwrap();
        let target = ReportImpactTarget {
            view_id: view,
            generation: before.generation,
        };
        let mut impact = ReportImpact::default();
        let cheap = Limits {
            max_work: ordinary.receipt().work_units + 1,
            ..limits.clone()
        };
        let limited = database.prepare_report_impact(
            &correction,
            &cheap,
            ReportImpactCheck {
                target,
                summary: &mut impact,
            },
        );
        assert_eq!(limited.unwrap_err().code, "WORK_LIMIT");
        assert_eq!(impact, ReportImpact::default());
        assert_eq!(database.snapshot_ref(view).unwrap().commit, commit);

        let exact = Limits {
            max_work: ordinary.receipt().work_units + 2,
            ..limits
        };
        let with_impact = database
            .prepare_report_impact(
                &correction,
                &exact,
                ReportImpactCheck {
                    target,
                    summary: &mut impact,
                },
            )
            .unwrap();
        assert_eq!(
            with_impact.receipt().work_units,
            ordinary.receipt().work_units + 2
        );
        assert_eq!(
            with_impact.receipt().staged_bytes_estimate,
            ordinary.receipt().staged_bytes_estimate
        );
        assert_eq!(
            impact,
            ReportImpact {
                changed_distinct_rows: 2,
                added_multiplicity: 1,
                removed_multiplicity: 1
            }
        );
        assert_eq!(database.snapshot_ref(view).unwrap().result.rows()[&null], 2);
        database.publish(with_impact).unwrap();
        let after = database.snapshot_ref(view).unwrap();
        assert_eq!(after.commit, commit + 1);
        assert_eq!(after.result.rows().len(), 2_999);
        assert_eq!(
            (after.result.rows()[&null], after.result.rows()[&tag]),
            (1, 2)
        );
    }

    #[test]
    fn summary_uses_consolidated_changes_and_checks_multiplicity_overflow() {
        let mut budget = WorkBudget::unbounded();
        let mut delta = Delta::default();
        delta.add(vec![Value::Int64(Some(0))], i128::MAX).unwrap();
        delta.add(vec![Value::Int64(Some(0))], -i128::MAX).unwrap();
        delta.add(vec![Value::Int64(Some(1))], i128::MIN).unwrap();
        assert_eq!(
            ReportImpact::from_delta(&delta, &mut budget).unwrap(),
            ReportImpact {
                changed_distinct_rows: 1,
                added_multiplicity: 0,
                removed_multiplicity: 1_u128 << 127,
            }
        );
        delta.add(vec![Value::Int64(Some(2))], i128::MIN).unwrap();
        assert_eq!(
            ReportImpact::from_delta(&delta, &mut budget)
                .unwrap_err()
                .code,
            "NUMERIC_OVERFLOW"
        );
    }
}
