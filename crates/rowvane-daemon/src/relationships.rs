use rowvane_core::{
    DataType, Error, Result, Value,
    database::TableRows,
    durable::{DecimalU64, DurableState, Id},
    limits::Limits,
    types::MAX_TEXT_BYTES,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MAX_INPUT_ROWS: usize = 100_000;
const SAMPLE_KEYS: usize = 8;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ColumnSelection {
    table_id: Id,
    column_id: Id,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Relationship {
    fact: ColumnSelection,
    dimension: ColumnSelection,
}

#[derive(Serialize)]
pub(crate) struct Completeness<'a> {
    total_facts: DecimalU64,
    matched_facts: DecimalU64,
    unmatched_facts: DecimalU64,
    key_type: DataType,
    missing_keys: Vec<&'a Value>,
}

#[derive(Serialize)]
pub(crate) struct Fanout {
    total_facts: DecimalU64,
    total_dimensions: DecimalU64,
    matched_facts: DecimalU64,
    unmatched_facts: DecimalU64,
    multiply_matched_facts: DecimalU64,
    inner_rows: DecimalU64,
    left_rows: DecimalU64,
    excess_copies: DecimalU64,
    key_type: DataType,
}

struct RelationshipScan<'a> {
    facts: &'a TableRows,
    dimensions: &'a TableRows,
    fact_index: usize,
    dimension_index: usize,
    key_type: DataType,
}

impl Relationship {
    pub(crate) fn check<'a>(
        &self,
        state: &'a DurableState,
        limits: &Limits,
    ) -> Result<Completeness<'a>> {
        let RelationshipScan {
            facts,
            dimensions,
            fact_index,
            dimension_index,
            key_type,
        } = self.prepare_scan(state, limits, false)?;
        let mut keys = BTreeSet::new();
        for row in dimensions.values() {
            let key = &row[dimension_index];
            if !key.is_null() {
                keys.insert(key);
            }
        }
        let mut matched = 0;
        let mut missing = BTreeSet::new();
        for row in facts.values() {
            let key = &row[fact_index];
            if !key.is_null() && keys.contains(key) {
                matched += 1;
            } else if missing.len() < SAMPLE_KEYS {
                missing.insert(key);
            }
        }
        Ok(Completeness {
            total_facts: DecimalU64::new(facts.len() as u64),
            matched_facts: DecimalU64::new(matched),
            unmatched_facts: DecimalU64::new(facts.len() as u64 - matched),
            key_type,
            missing_keys: missing.into_iter().collect(),
        })
    }

    pub(crate) fn fanout(&self, state: &DurableState, limits: &Limits) -> Result<Fanout> {
        let RelationshipScan {
            facts,
            dimensions,
            fact_index,
            dimension_index,
            key_type,
        } = self.prepare_scan(state, limits, true)?;
        let mut counts = BTreeMap::new();
        for row in dimensions.values() {
            let key = &row[dimension_index];
            if !key.is_null() {
                *counts.entry(key).or_insert(0_u64) += 1;
            }
        }
        let mut matched = 0;
        let mut multiplied = 0;
        let mut inner = 0;
        for row in facts.values() {
            let matches = counts.get(&row[fact_index]).copied().unwrap_or(0);
            matched += u64::from(matches > 0);
            multiplied += u64::from(matches > 1);
            inner += matches;
        }
        // Each table contributes to the same bounded input row count, so even the
        // largest possible product of their lengths fits in a u64.
        let unmatched = facts.len() as u64 - matched;
        Ok(Fanout {
            total_facts: DecimalU64::new(facts.len() as u64),
            total_dimensions: DecimalU64::new(dimensions.len() as u64),
            matched_facts: DecimalU64::new(matched),
            unmatched_facts: DecimalU64::new(unmatched),
            multiply_matched_facts: DecimalU64::new(multiplied),
            inner_rows: DecimalU64::new(inner),
            left_rows: DecimalU64::new(inner + unmatched),
            excess_copies: DecimalU64::new(inner - matched),
            key_type,
        })
    }

    fn prepare_scan<'a>(
        &self,
        state: &'a DurableState,
        limits: &Limits,
        fanout: bool,
    ) -> Result<RelationshipScan<'a>> {
        if self.fact.table_id == self.dimension.table_id {
            return Err(Error::new(
                "RELATIONSHIP_TABLES",
                "choose distinct fact and dimension tables",
            ));
        }
        let (fact_index, key_type) = self.fact.resolve(state)?;
        let (dimension_index, dimension_type) = self.dimension.resolve(state)?;
        if key_type != dimension_type {
            return Err(Error::new("TYPE_MISMATCH", "relationship key types differ"));
        }
        let database = state.database();
        let facts = database.table_rows(self.fact.table_id.as_str())?;
        let dimensions = database.table_rows(self.dimension.table_id.as_str())?;
        let input_rows = facts.len().saturating_add(dimensions.len());
        let maximum_key_bytes = if key_type == DataType::Text {
            MAX_TEXT_BYTES
        } else {
            32
        };
        let samples = if fanout { 0 } else { SAMPLE_KEYS };
        let entry_bytes = if fanout { 96 } else { 64 };
        let staging = (dimensions.len() as u64)
            .saturating_mul(entry_bytes)
            .saturating_add((samples * maximum_key_bytes * 8) as u64 + 4096);
        if input_rows > MAX_INPUT_ROWS || staging > limits.max_staged_bytes {
            return Err(limit());
        }
        let comparisons = 16 * u64::from(dimensions.len().max(1).ilog2() + 1);
        let work = facts
            .values()
            .map(|row| key_work(&row[fact_index], comparisons + samples as u64))
            .chain(
                dimensions
                    .values()
                    .map(|row| key_work(&row[dimension_index], comparisons)),
            )
            .fold(
                (input_rows as u64).saturating_mul(if fanout { 2 } else { 1 }),
                u64::saturating_add,
            );
        if work > limits.max_work {
            return Err(limit());
        }
        Ok(RelationshipScan {
            facts,
            dimensions,
            fact_index,
            dimension_index,
            key_type,
        })
    }
}

impl ColumnSelection {
    fn resolve(&self, state: &DurableState) -> Result<(usize, DataType)> {
        let table = state.current_table_definition(&self.table_id)?;
        table
            .columns
            .iter()
            .enumerate()
            .find(|(_, column)| column.column_id == self.column_id)
            .map(|(index, column)| (index, column.data_type))
            .ok_or_else(|| Error::new("UNKNOWN_COLUMN", "relationship column is unavailable"))
    }
}

fn key_work(key: &Value, comparisons: u64) -> u64 {
    let width = match key {
        Value::Text(Some(text)) => text.len() as u64 + 1,
        _ => 1,
    };
    width.saturating_mul(comparisons)
}

fn limit() -> Error {
    Error::new(
        "COMPLETENESS_LIMIT",
        "relationship exceeds the bounded scan",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rowvane_core::{
        Identifier,
        database::Mutation,
        durable::{
            DurablePreparation, RegistrationDefinition, Request, StoredColumn, TableDefinition,
        },
    };

    #[test]
    fn reports_a_bounded_sample_and_refuses_inadequate_scan_resources() {
        let defaults = Limits::default();
        let mut state = DurableState::new(defaults.clone());
        let id = |number| Id::new(&format!("56f35ee8-9198-4ca9-ba17-{number:012x}")).unwrap();
        let publish = |state: &mut DurableState, transition| {
            let DurablePreparation::Pending(prepared) = transition else {
                panic!("expected fresh fixture transition");
            };
            state.publish(*prepared).unwrap();
        };
        for (number, name) in [(1, "facts"), (2, "dimensions")] {
            let column = id(number + 2);
            let transition = state
                .prepare_table(
                    id(number),
                    TableDefinition {
                        name: Identifier::new(name, false).unwrap(),
                        primary_key_column_id: column.clone(),
                        columns: vec![StoredColumn {
                            column_id: column,
                            name: Identifier::new("key", false).unwrap(),
                            data_type: DataType::Text,
                            nullable: false,
                        }],
                    },
                )
                .unwrap();
            publish(&mut state, transition);
        }
        let producer = id(5);
        let registration = state
            .prepare_producer(
                producer.clone(),
                RegistrationDefinition {
                    label: "Relationship fixture".into(),
                },
            )
            .unwrap();
        publish(&mut state, registration);
        let inserted = state
            .prepare_submit(
                &producer,
                1,
                Request {
                    schema_versions: Default::default(),
                    expected_commit: None,
                    operations: (0..10)
                        .map(|number| Mutation::Insert {
                            table_id: id(1).as_str().into(),
                            row: vec![Value::Text(Some(format!("{}-{number}", "x".repeat(100))))],
                        })
                        .collect(),
                },
            )
            .unwrap();
        publish(&mut state, inserted);
        let selected = Relationship {
            fact: ColumnSelection {
                table_id: id(1),
                column_id: id(3),
            },
            dimension: ColumnSelection {
                table_id: id(2),
                column_id: id(4),
            },
        };
        let result = selected.check(&state, &defaults).unwrap();
        assert_eq!(result.total_facts.get(), 10);
        assert_eq!(result.matched_facts.get(), 0);
        assert_eq!(result.unmatched_facts.get(), 10);
        assert_eq!(result.missing_keys.len(), 8);
        let fanout = selected.fanout(&state, &defaults).unwrap();
        assert_eq!(fanout.inner_rows.get(), 0);
        assert_eq!(fanout.left_rows.get(), 10);
        assert_eq!(fanout.excess_copies.get(), 0);
        for limits in [
            Limits {
                max_work: 2_000,
                ..defaults.clone()
            },
            Limits {
                max_staged_bytes: 0,
                ..defaults
            },
        ] {
            assert!(matches!(selected.check(&state, &limits),
                Err(error) if error.code == "COMPLETENESS_LIMIT"));
            assert!(matches!(selected.fanout(&state, &limits),
                Err(error) if error.code == "COMPLETENESS_LIMIT"));
        }
        assert_eq!(state.commit(), 4);
    }
}
