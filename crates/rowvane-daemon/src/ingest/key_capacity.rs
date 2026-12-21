use super::{MAX_FILE_BYTES, Manifest};
use crate::{
    api::{
        ReadCut,
        source_key::{CapacityRequest, MAX_KEY_REQUEST_BYTES, project_capacity},
    },
    client_submit::Client,
    json_size::wire_size,
};
use rowvane_core::{
    Error, Result, Value,
    durable::{
        DecimalU64, MAX_SOURCE_KEY_PROJECTION_KEYS, MAX_SOURCE_KEYS, SourceBatch, SourceChange,
    },
};
use serde::Serialize;
use std::collections::BTreeMap;

const MAX_PROJECTED_KEYS: usize = 2 * MAX_SOURCE_KEYS;

#[derive(Default)]
pub(super) struct RemainingKeys {
    first_offsets: BTreeMap<Value, u64>,
    encoded_bytes: usize,
}

fn projection_limit() -> Error {
    Error::new(
        "IMPORT_KEY_CAPACITY_LIMIT",
        "remaining distinct import keys exceed the bounded capacity check",
    )
}

impl RemainingKeys {
    fn add(&mut self, key: &Value, offset: u64) -> Result<()> {
        if self.first_offsets.contains_key(key) {
            return Ok(());
        }
        if self.first_offsets.len() >= MAX_PROJECTED_KEYS {
            return Err(projection_limit());
        }
        let bytes = wire_size(key, MAX_FILE_BYTES as usize - self.encoded_bytes)
            .ok_or_else(projection_limit)?;
        self.encoded_bytes += bytes;
        self.first_offsets.insert(key.clone(), offset);
        Ok(())
    }

    pub(super) fn add_batch(&mut self, batch: &SourceBatch, primary_key: usize) -> Result<()> {
        for event in &batch.events {
            let key = match &event.change {
                SourceChange::Upsert { row } => &row[primary_key],
                SourceChange::Delete { key } => key,
            };
            self.add(key, batch.offset.get())?;
        }
        Ok(())
    }

    pub(super) async fn project(
        self,
        client: &Client,
        manifest: &Manifest,
        cut: &ReadCut,
        registered: bool,
        request_bytes: usize,
    ) -> Result<CapacityReport> {
        let distinct = self.first_offsets.len();
        if !registered {
            return CapacityReport::new(
                0,
                MAX_SOURCE_KEYS as u64,
                distinct,
                self.first_offsets.into_values().collect(),
            );
        }
        let limit = MAX_KEY_REQUEST_BYTES.min(request_bytes);
        let mut keys = self.first_offsets.into_iter().peekable();
        let mut unseen_offsets = Vec::new();
        let mut capacity = None;
        loop {
            let mut request = CapacityRequest {
                expected: ReadCut {
                    instance_id: cut.instance_id.clone(),
                    run_id: cut.run_id.clone(),
                    published_commit: cut.published_commit,
                },
                keys: Vec::new(),
            };
            let mut used = wire_size(&request, limit).ok_or_else(projection_limit)?;
            let mut offsets = Vec::new();
            while let Some((key, _)) = keys.peek() {
                if request.keys.len() == MAX_SOURCE_KEY_PROJECTION_KEYS {
                    break;
                }
                let size = wire_size(key, limit).ok_or_else(projection_limit)?
                    + usize::from(!request.keys.is_empty());
                if used + size > limit {
                    if request.keys.is_empty() {
                        return Err(projection_limit());
                    }
                    break;
                }
                let (key, offset) = keys.next().expect("peeked import key");
                request.keys.push(key);
                offsets.push(offset);
                used += size;
            }
            let observed = project_capacity(client, &manifest.source_id, &request).await?;
            let numbers = (
                observed.retained_keys.get(),
                observed.key_limit.get(),
                observed.remaining_keys.get(),
            );
            if observed.table_id != manifest.table_id
                || observed.epoch != manifest.epoch
                || observed.schema_version != manifest.schema_version.unwrap_or(DecimalU64::new(1))
                || numbers.1 == 0
                || numbers.1.checked_sub(numbers.0) != Some(numbers.2)
                || capacity.is_some_and(|previous| previous != numbers)
            {
                return Err(Error::new(
                    "IMPORT_CUT_CHANGED",
                    "the retained key capacity changed during validation",
                ));
            }
            capacity = Some(numbers);
            unseen_offsets.extend(
                offsets
                    .into_iter()
                    .zip(observed.unseen)
                    .filter_map(|(offset, unseen)| unseen.then_some(offset)),
            );
            if keys.peek().is_none() {
                return CapacityReport::new(numbers.0, numbers.1, distinct, unseen_offsets);
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct CapacityReport {
    retained_keys: DecimalU64,
    key_limit: DecimalU64,
    remaining_keys: DecimalU64,
    remaining_distinct_keys: DecimalU64,
    unseen_keys: DecimalU64,
    projected_retained_keys: DecimalU64,
    first_exceeding_offset: Option<DecimalU64>,
}

impl CapacityReport {
    fn new(retained: u64, limit: u64, distinct: usize, mut unseen: Vec<u64>) -> Result<Self> {
        let remaining = limit.checked_sub(retained).ok_or_else(projection_limit)?;
        let unseen_count = unseen.len() as u64;
        if (distinct as u64)
            .checked_sub(unseen_count)
            .is_none_or(|known| known > retained)
        {
            return Err(Error::new(
                "IMPORT_SOURCE_INCONSISTENT",
                "the returned key membership exceeds the retained key count",
            ));
        }
        let projected = retained
            .checked_add(unseen_count)
            .ok_or_else(projection_limit)?;
        let first_exceeding_offset = if unseen_count > remaining {
            unseen.sort_unstable();
            Some(DecimalU64::new(unseen[remaining as usize]))
        } else {
            None
        };
        Ok(Self {
            retained_keys: DecimalU64::new(retained),
            key_limit: DecimalU64::new(limit),
            remaining_keys: DecimalU64::new(remaining),
            remaining_distinct_keys: DecimalU64::new(distinct as u64),
            unseen_keys: DecimalU64::new(unseen_count),
            projected_retained_keys: DecimalU64::new(projected),
            first_exceeding_offset,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rowvane_core::durable::{Id, SourceEvent};

    #[test]
    fn remaining_key_projection_deduplicates_exact_values_and_includes_deletes() {
        let mut keys = RemainingKeys::default();
        let text = |value: &str| Value::Text(Some(value.to_owned()));
        let event = |change| SourceEvent {
            revision: Some(DecimalU64::new(1)),
            change,
        };
        let batch = |offset, events| SourceBatch {
            source_id: Id::new("89f93988-8e04-4dcb-aa90-000000000002").unwrap(),
            schema_version: None,
            epoch: DecimalU64::new(1),
            partition: 0,
            offset: DecimalU64::new(offset),
            events,
        };
        keys.add_batch(
            &batch(
                8,
                vec![
                    event(SourceChange::Upsert {
                        row: vec![text("fixture\r\nexact")],
                    }),
                    event(SourceChange::Delete {
                        key: text("fixture\nexact"),
                    }),
                ],
            ),
            0,
        )
        .unwrap();
        keys.add_batch(
            &batch(
                11,
                vec![
                    event(SourceChange::Delete {
                        key: text("fixture\r\nexact"),
                    }),
                    event(SourceChange::Upsert {
                        row: vec![text("new")],
                    }),
                ],
            ),
            0,
        )
        .unwrap();
        assert_eq!(keys.first_offsets.len(), 3);
        assert_eq!(keys.first_offsets[&text("fixture\r\nexact")], 8);
        assert_eq!(keys.first_offsets[&text("fixture\nexact")], 8);
        assert_eq!(keys.first_offsets[&text("new")], 11);
    }

    #[test]
    fn projection_identifies_first_batch_beyond_capacity_in_import_order() {
        let exact = CapacityReport::new(3, 5, 4, vec![11, 8]).unwrap();
        assert_eq!(exact.projected_retained_keys.get(), 5);
        assert!(exact.first_exceeding_offset.is_none());
        let exceeded = CapacityReport::new(3, 5, 5, vec![11, 8, 5, 9]).unwrap();
        assert_eq!(exceeded.projected_retained_keys.get(), 7);
        assert_eq!(exceeded.first_exceeding_offset.unwrap().get(), 9);
        let full = CapacityReport::new(5, 5, 2, vec![12, 10]).unwrap();
        assert_eq!(full.first_exceeding_offset.unwrap().get(), 10);
    }

    #[test]
    fn impossible_membership_cannot_produce_a_projection() {
        for (retained, distinct, unseen) in [(0, 1, vec![]), (1, 4, vec![2, 3]), (2, 1, vec![2, 3])]
        {
            assert!(CapacityReport::new(retained, 5, distinct, unseen).is_err());
        }
    }
}
