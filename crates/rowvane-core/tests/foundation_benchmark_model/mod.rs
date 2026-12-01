use crate::database_support::*;
use rowvane_core::{
    Result, Row, Value,
    database::{Batch, Database, Mutation},
    limits::Limits,
};
use serde::Serialize;
use std::collections::BTreeMap;

pub const SEED: u64 = 0x72_6f_77_76_61_6e_65;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Update(i64),
    MoveDimension,
    DeleteReinsert(i64),
}

#[derive(Clone, Copy, Serialize)]
pub struct Profile {
    pub name: &'static str,
    pub facts: i64,
    pub customers: i64,
    pub groups: i64,
    pub hot_percent: u64,
    pub null_percent: u64,
    pub action: Action,
}

const BALANCED: Profile = Profile {
    name: "selective_1000",
    facts: 1_000,
    customers: 100,
    groups: 20,
    hot_percent: 0,
    null_percent: 10,
    action: Action::Update(1),
};

const BALANCED_10K: Profile = Profile {
    name: "selective_10000",
    facts: 10_000,
    customers: 1_000,
    groups: 100,
    ..BALANCED
};

pub const PROFILES: [Profile; 9] = [
    BALANCED,
    BALANCED_10K,
    Profile {
        name: "selective_100000",
        facts: 100_000,
        customers: 1_000,
        ..BALANCED_10K
    },
    Profile {
        name: "selective_skew",
        hot_percent: 80,
        ..BALANCED_10K
    },
    Profile {
        name: "dimension_fan_out",
        hot_percent: 80,
        action: Action::MoveDimension,
        ..BALANCED_10K
    },
    Profile {
        name: "whole_table_batch",
        action: Action::Update(1_000),
        ..BALANCED
    },
    Profile {
        name: "delete_reinsert",
        action: Action::DeleteReinsert(100),
        ..BALANCED_10K
    },
    Profile {
        name: "many_groups",
        facts: 10_000,
        customers: 10_000,
        groups: 10_000,
        ..BALANCED
    },
    Profile {
        name: "one_group_null_heavy",
        groups: 1,
        null_percent: 85,
        ..BALANCED_10K
    },
];

#[derive(Clone, Copy)]
struct Fact {
    customer: i64,
    amount: Option<i64>,
}

pub struct Model {
    facts: BTreeMap<i64, Fact>,
    dimensions: BTreeMap<i64, String>,
}

fn mix(key: u64) -> u64 {
    let mut value = key ^ SEED;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn fact(profile: Profile, key: i64) -> Fact {
    let random = mix(key as u64);
    let customer = if random % 100 < profile.hot_percent {
        1
    } else {
        (key - 1) % profile.customers + 1
    };
    let amount = ((random >> 16) % 100 >= profile.null_percent)
        .then_some(((random >> 32) % 10_001) as i64 - 5_000);
    Fact { customer, amount }
}

fn segment(group: i64) -> String {
    format!("group-{group}")
}

pub fn wide(value: i128) -> Value {
    Value::Int128(Some(value))
}

impl Model {
    pub fn new(profile: Profile) -> Self {
        Self {
            facts: (1..=profile.facts)
                .map(|key| (key, fact(profile, key)))
                .collect(),
            dimensions: (1..=profile.customers)
                .map(|key| (key, segment((key - 1) % profile.groups + 1)))
                .collect(),
        }
    }

    pub fn input_rows(&self) -> impl Iterator<Item = Mutation> + '_ {
        self.dimensions
            .iter()
            .map(|(&key, group)| insert(CUSTOMERS, vec![i(key), t(group)]))
            .chain(
                self.facts
                    .iter()
                    .map(|(&key, row)| insert(ORDERS, order(key, row.customer, row.amount))),
            )
    }

    pub fn distribution(&self) -> (usize, usize) {
        let hot = self
            .facts
            .values()
            .filter(|fact| fact.customer == 1)
            .count();
        let nulls = self
            .facts
            .values()
            .filter(|fact| fact.amount.is_none())
            .count();
        (hot, nulls)
    }

    pub fn change(&self, profile: Profile, step: usize) -> Batch {
        batch(match profile.action {
            Action::Update(width) => {
                let offset = (mix(step as u64) % profile.facts as u64) as i64;
                (0..width.min(profile.facts))
                    .map(|index| {
                        let key = (offset + index) % profile.facts + 1;
                        let row = self.facts[&key];
                        upsert(
                            ORDERS,
                            order(key, row.customer, Some(row.amount.unwrap_or(0) + 1)),
                        )
                    })
                    .collect()
            }
            Action::MoveDimension => {
                let next = if step.is_multiple_of(2) {
                    profile.groups + 1
                } else {
                    1
                };
                vec![upsert(CUSTOMERS, vec![i(1), t(&segment(next))])]
            }
            Action::DeleteReinsert(width) => (1..=width.min(profile.facts))
                .map(|key| {
                    if step.is_multiple_of(2) {
                        delete(ORDERS, key)
                    } else {
                        let row = fact(profile, key);
                        insert(ORDERS, order(key, row.customer, row.amount))
                    }
                })
                .collect(),
        })
    }

    pub fn apply(&mut self, batch: &Batch) {
        for operation in &batch.operations {
            match operation {
                Mutation::Insert { table_id, row } | Mutation::Upsert { table_id, row } => {
                    match (table_id.as_str(), row.as_slice()) {
                        (
                            ORDERS,
                            [
                                Value::Int64(Some(key)),
                                Value::Int64(Some(customer)),
                                Value::Int64(amount),
                            ],
                        ) => {
                            self.facts.insert(
                                *key,
                                Fact {
                                    customer: *customer,
                                    amount: *amount,
                                },
                            );
                        }
                        (CUSTOMERS, [Value::Int64(Some(key)), Value::Text(Some(group))]) => {
                            self.dimensions.insert(*key, group.clone());
                        }
                        _ => panic!("benchmark fixture produced an unsupported mutation"),
                    }
                }
                Mutation::Delete {
                    table_id,
                    key: Value::Int64(Some(key)),
                } if table_id == ORDERS => {
                    assert!(self.facts.remove(key).is_some());
                }
                _ => panic!("benchmark fixture produced an unsupported mutation"),
            }
        }
    }

    pub fn recompute(&self) -> BTreeMap<Row, i128> {
        let mut groups: BTreeMap<&str, (i128, i128, i128)> = BTreeMap::new();
        for row in self.facts.values() {
            if let Some(group) = self.dimensions.get(&row.customer) {
                let (sum, count, priced) = groups.entry(group).or_default();
                *count += 1;
                if let Some(amount) = row.amount {
                    *sum += i128::from(amount);
                    *priced += 1;
                }
            }
        }
        groups
            .into_iter()
            .map(|(group, (sum, count, priced))| {
                let total = Value::Int128((priced > 0).then_some(sum));
                (vec![t(group), total, wide(count), wide(priced)], 1)
            })
            .collect()
    }
}

pub fn initialized(profile: Profile, limits: Limits) -> Result<(Database, Model)> {
    let batch_size = limits.max_batch_ops;
    let mut db = orders(limits);
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE)?;
    let model = Model::new(profile);
    let operations: Vec<_> = model.input_rows().collect();
    for chunk in operations.chunks(batch_size) {
        db.apply_batch(&batch(chunk.to_vec()))?;
    }
    Ok((db, model))
}
