use super::*;
#[cfg(test)]
use crate::DataType;

pub(crate) type BeforeImages = BTreeMap<String, BTreeMap<Value, Option<Row>>>;

impl Database {
    pub(crate) fn uses_cold_rows(&self) -> bool {
        self.cold_rows.is_some()
    }
    pub(crate) fn evict_base_rows(&mut self) {
        if self.cold_rows.is_none() {
            let counts = self
                .tables
                .iter_mut()
                .map(|(id, table)| {
                    let rows = std::mem::take(&mut table.rows);
                    (id.clone(), rows.len())
                })
                .collect();
            self.cold_rows = Some(Arc::new(counts));
        }
    }

    pub(crate) fn cold_row_count(&self, table: &str) -> Option<usize> {
        self.cold_rows.as_ref()?.get(table).copied()
    }

    pub(super) fn cold_counts_bytes(&self) -> u64 {
        self.cold_rows
            .iter()
            .flat_map(|counts| counts.keys())
            .map(|id| id.capacity() as u64 + 96)
            .fold(0, u64::saturating_add)
    }
}

#[test]
fn cold_before_images_retract_rows_under_a_state_limit_below_the_base() {
    let table = "88000000-0000-4000-8000-000000000021";
    let view = "88000000-0000-4000-8000-000000000022";
    let name = |name| Identifier::new(name, false).unwrap();
    let limits = Limits::default();
    let mut resident = Database::new(limits.clone());
    resident
        .create_table(
            table,
            name("facts"),
            Schema::new(
                vec![
                    Column {
                        name: name("id"),
                        data_type: DataType::Int64,
                        nullable: false,
                    },
                    Column {
                        name: name("label"),
                        data_type: DataType::Text,
                        nullable: false,
                    },
                ],
                0,
            )
            .unwrap(),
        )
        .unwrap();
    resident
        .register_view(
            view,
            name("counted"),
            "SELECT COUNT(*) AS n FROM facts WHERE label IS NOT NULL",
        )
        .unwrap();
    let row = |key| vec![Value::Int64(Some(key)), Value::Text(Some("x".repeat(8192)))];
    resident
        .apply_batch(&Batch {
            expected_commit: None,
            operations: (1..=32)
                .map(|key| Mutation::Insert {
                    table_id: table.into(),
                    row: row(key),
                })
                .collect(),
        })
        .unwrap();
    let mutation = Batch {
        expected_commit: Some(3),
        operations: vec![
            Mutation::Delete {
                table_id: table.into(),
                key: Value::Int64(Some(1)),
            },
            Mutation::Upsert {
                table_id: table.into(),
                row: vec![Value::Int64(Some(2)), Value::Text(Some("revised".into()))],
            },
        ],
    };
    let mut cold = resident.clone();
    cold.evict_base_rows();
    let allowance = Limits {
        max_state_bytes: cold.estimated_bytes() + 4096,
        ..limits
    };
    assert!(resident.estimated_bytes() > allowance.max_state_bytes);
    let before = BTreeMap::from([(
        table.into(),
        BTreeMap::from([
            (Value::Int64(Some(1)), Some(row(1))),
            (Value::Int64(Some(2)), Some(row(2))),
        ]),
    )]);
    let candidate = cold
        .prepare_cold_policy(&mutation, &allowance, false, &before)
        .unwrap();
    assert_eq!(
        candidate.database().snapshot(view).unwrap(),
        resident
            .prepare(&mutation)
            .unwrap()
            .database()
            .snapshot(view)
            .unwrap()
    );
    assert!(candidate.database().estimated_bytes() <= allowance.max_state_bytes);
    assert_eq!(candidate.database().cold_row_count(table), Some(31));
    assert_eq!(cold.cold_row_count(table), Some(32));
    assert!(
        cold.prepare_cold_policy(&mutation, &allowance, false, &BTreeMap::new())
            .is_err()
    );
}
