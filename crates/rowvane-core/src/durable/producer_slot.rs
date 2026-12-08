use super::{producer::Producer, state::EngineCandidate, *};
use crate::{Error, Result, database::Batch};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

pub const DELIVERY_PRODUCER_LABEL_PREFIX: &str = "RowVane managed delivery ";
pub(super) const VERSION: &str = "2";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSlotKey {
    pub slot: u8,
    pub generation: DecimalU64,
}

impl ProducerSlotKey {
    pub(super) fn validate(self) -> Result<()> {
        if self.slot == 0 || usize::from(self.slot) > MAX_PRODUCERS || self.generation.get() == 0 {
            return Err(Error::new(
                "INVALID_PRODUCER_SLOT",
                "slot or generation is outside its valid range",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProducerSlotAction {
    Adopt {
        producer_id: Id,
    },
    Activate {
        producer_id: Id,
        definition: RegistrationDefinition,
    },
    Retire {
        last_sequence: DecimalU64,
        last_request_sha256: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSlotRequest {
    pub key: ProducerSlotKey,
    pub operation_id: Id,
    pub expected_commit: DecimalU64,
    pub action: ProducerSlotAction,
}

impl ProducerSlotRequest {
    fn validate(&self) -> Result<()> {
        self.key.validate()?;
        if let ProducerSlotAction::Retire {
            last_sequence,
            last_request_sha256,
        } = &self.action
            && ((last_sequence.get() == 0) != last_request_sha256.is_none()
                || last_request_sha256.as_ref().is_some_and(|digest| {
                    digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                }))
        {
            return Err(Error::new(
                "INVALID_PRODUCER_RECEIPT",
                "retirement requires the last observed sequence and digest",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSlotReceipt {
    pub key: ProducerSlotKey,
    pub operation_id: Id,
    pub producer_id: Id,
    pub commit: DecimalU64,
    pub active: bool,
}

#[derive(Debug, Serialize)]
pub struct ProducerInventoryEntry<'a> {
    pub producer_id: &'a Id,
    pub key: Option<ProducerSlotKey>,
    pub active: bool,
    pub label: Option<&'a str>,
    pub gateway_managed: bool,
    pub high_water_sequence: Option<DecimalU64>,
    pub latest_request_sha256: Option<&'a str>,
}

impl<'a> ProducerInventoryEntry<'a> {
    fn from_producer(
        producer_id: &'a Id,
        key: Option<ProducerSlotKey>,
        producer: Option<&'a Producer>,
    ) -> Self {
        let label = producer.map(|p| p.registration().definition.label.as_str());
        Self {
            producer_id,
            key,
            active: producer.is_some(),
            label,
            gateway_managed: label
                .is_some_and(|label| delivery_producer_label_matches(producer_id, label)),
            high_water_sequence: producer.map(|p| DecimalU64::new(p.high_water)),
            latest_request_sha256: producer
                .and_then(|p| p.latest.as_ref().map(|latest| latest.sha256.as_str())),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSlotPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub adopted: bool,
    pub retired_batches: DecimalU64,
    pub request: ProducerSlotRequest,
    pub receipt: ProducerSlotReceipt,
}

impl ProducerSlotPayload {
    pub(super) fn validate(&self) -> Result<()> {
        self.request.validate()?;
        let receipt = &self.receipt;
        let valid_action = match &self.request.action {
            ProducerSlotAction::Adopt { producer_id } => {
                self.adopted
                    && receipt.active
                    && receipt.key.generation.get() == 1
                    && &receipt.producer_id == producer_id
            }
            ProducerSlotAction::Activate {
                producer_id,
                definition,
            } => {
                super::producer::validate_registration(definition)?;
                receipt.active
                    && &receipt.producer_id == producer_id
                    && !delivery_producer_label_matches(producer_id, &definition.label)
                    && (receipt.key.generation.get() != 1 || !self.adopted)
            }
            ProducerSlotAction::Retire { last_sequence, .. } => {
                !receipt.active
                    && self.retired_batches.get() >= last_sequence.get()
                    && (receipt.key.generation.get() != 1 || self.retired_batches == *last_sequence)
            }
        };
        if !valid_action
            || receipt.key != self.request.key
            || receipt.operation_id != self.request.operation_id
            || self.request.expected_commit.get().checked_add(1) != Some(receipt.commit.get())
            || (receipt.active
                && receipt.key.generation.get() == 1
                && self.retired_batches.get() != 0)
            || self
                .omitted_commits()
                .is_none_or(|omitted| omitted >= receipt.commit.get())
        {
            return Err(Error::new(
                "INVALID_DURABLE_PAYLOAD",
                "producer slot receipt differs from its lifecycle operation",
            ));
        }
        Ok(())
    }

    // Old generations' bodies are dropped. Their writes still occupy durable
    // commit positions before this lifecycle receipt.
    pub(super) fn omitted_commits(&self) -> Option<u64> {
        let first_active = self.receipt.active && self.receipt.key.generation.get() == 1;
        self.receipt
            .key
            .generation
            .get()
            .checked_sub(1)?
            .checked_mul(2)?
            .checked_add(u64::from(!self.receipt.active))?
            .checked_add(u64::from(self.adopted && !first_active))?
            .checked_add(self.retired_batches.get())
    }
}

pub(super) type ProducerSlots = BTreeMap<u8, Arc<ProducerSlotPayload>>;

pub fn delivery_producer_label_matches(producer: &Id, label: &str) -> bool {
    label.strip_prefix(DELIVERY_PRODUCER_LABEL_PREFIX) == Some(producer.as_str())
}

fn stale() -> Error {
    Error::new(
        "PRODUCER_GENERATION_STALE",
        "producer slot generation is no longer current",
    )
}

fn vacant() -> Error {
    Error::new(
        "PRODUCER_SLOT_VACANT",
        "producer slot has no active generation",
    )
}

impl DurableState {
    pub fn producer_inventory(&self) -> impl Iterator<Item = ProducerInventoryEntry<'_>> {
        let direct = self
            .producers
            .iter()
            .filter(|(id, _)| !self.slot_reserves(id))
            .map(|(id, producer)| ProducerInventoryEntry::from_producer(id, None, Some(producer)));
        let slots = self.producer_slots().map(|record| {
            let receipt = &record.receipt;
            let producer = self.producers.get(&receipt.producer_id).map(Arc::as_ref);
            ProducerInventoryEntry::from_producer(&receipt.producer_id, Some(receipt.key), producer)
        });
        direct.chain(slots)
    }

    pub fn producer_slots(&self) -> impl ExactSizeIterator<Item = &ProducerSlotPayload> {
        self.slots.values().map(Arc::as_ref)
    }

    pub(super) fn slot_reserves(&self, producer_id: &Id) -> bool {
        self.producer_slots()
            .any(|slot| &slot.receipt.producer_id == producer_id)
    }

    fn owned_slot(&self, key: ProducerSlotKey) -> Result<&ProducerSlotPayload> {
        key.validate()?;
        let slot = self.slots.get(&key.slot).ok_or_else(vacant)?;
        if slot.receipt.key != key {
            return Err(stale());
        }
        Ok(slot)
    }

    pub(crate) fn slot_producer(&self, key: ProducerSlotKey) -> Result<&Id> {
        let slot = self.owned_slot(key)?;
        if !slot.receipt.active {
            return Err(vacant());
        }
        Ok(&slot.receipt.producer_id)
    }

    pub fn prepare_producer_slot(
        &self,
        request: ProducerSlotRequest,
    ) -> Result<DurablePreparation> {
        self.prepare_producer_slot_mode(request, false)
    }

    pub(super) fn prepare_producer_slot_mode(
        &self,
        request: ProducerSlotRequest,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        request.validate()?;
        let key = request.key;
        let prior = self.slots.get(&key.slot);
        if prior.is_some_and(|entry| entry.receipt.key.generation.get() > key.generation.get()) {
            return Err(stale());
        }
        if let Some(record) = self
            .producer_slots()
            .find(|entry| entry.request.operation_id == request.operation_id)
        {
            if record.request == request {
                return Ok(DurablePreparation::Existing(DurableReceipt::ProducerSlot(
                    record.receipt.clone(),
                )));
            }
            return Err(Error::new(
                "PRODUCER_SLOT_OPERATION_CONFLICT",
                "a retained operation has a different definition",
            ));
        }
        if self.commit() != request.expected_commit.get() {
            return Err(Error::new(
                "CONFLICT",
                "producer lifecycle guard does not match the published commit",
            ));
        }
        let commit = self
            .commit()
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let mut budget = self.budget(recovery)?;
        budget.charge((self.slots.len() + 1) as u64)?;
        budget.reserve_bytes((self.slots.len() as u64 + 1) * 128)?;

        let (producer_id, active, replacement) = match &request.action {
            ProducerSlotAction::Adopt { producer_id } => {
                if prior.is_some() || key.generation.get() != 1 || self.slot_reserves(producer_id) {
                    return Err(Error::new(
                        "PRODUCER_SLOT_OCCUPIED",
                        "adoption requires a new slot and a legacy producer",
                    ));
                }
                let label = self
                    .producer_label(producer_id)
                    .ok_or_else(|| Error::new("UNKNOWN_PRODUCER", "producer is not registered"))?;
                if delivery_producer_label_matches(producer_id, label) {
                    return Err(Error::new(
                        "PRODUCER_RESERVED",
                        "the delivery gateway owns this producer",
                    ));
                }
                (producer_id.clone(), true, None)
            }
            ProducerSlotAction::Activate {
                producer_id,
                definition,
            } => {
                if let Some(slot) = prior {
                    if slot.receipt.active || &slot.receipt.producer_id != producer_id {
                        return Err(Error::new(
                            "PRODUCER_SLOT_OCCUPIED",
                            "reuse requires the vacant slot's reserved producer",
                        ));
                    }
                    let next = slot
                        .receipt
                        .key
                        .generation
                        .get()
                        .checked_add(1)
                        .ok_or_else(|| {
                            Error::new("COUNTER_OVERFLOW", "producer generation exhausted")
                        })?;
                    if key.generation.get() != next {
                        return Err(stale());
                    }
                } else {
                    if key.generation.get() != 1 {
                        return Err(stale());
                    }
                    if self.producers.contains_key(producer_id) || self.slot_reserves(producer_id) {
                        return Err(Error::new(
                            "PRODUCER_CONFLICT",
                            "producer identity is already in use",
                        ));
                    }
                    self.require_producer_capacity()?;
                }
                if delivery_producer_label_matches(producer_id, &definition.label) {
                    return Err(Error::new(
                        "PRODUCER_RESERVED",
                        "the delivery gateway owns this label",
                    ));
                }
                super::producer::validate_registration(definition)?;
                budget.reserve_bytes(
                    (std::mem::size_of::<Producer>() + definition.label.len() + 512) as u64,
                )?;
                let registration = Transition::ProducerRegistration(ProducerPayload {
                    payload_version: "1".into(),
                    semantic_version: "1".into(),
                    producer_id: producer_id.clone(),
                    definition: definition.clone(),
                    receipt: RegistrationReceipt {
                        registration_commit: DecimalU64::new(commit),
                    },
                });
                let producer = Producer {
                    registration: Arc::new(registration),
                    high_water: 0,
                    latest: None,
                };
                (producer_id.clone(), true, Some(Arc::new(producer)))
            }
            ProducerSlotAction::Retire {
                last_sequence,
                last_request_sha256,
            } => {
                let producer_id = self.slot_producer(key)?;
                let producer = &self.producers[producer_id];
                if last_sequence.get() != producer.high_water
                    || last_request_sha256.as_ref() != producer.latest.as_ref().map(|r| &r.sha256)
                {
                    return Err(Error::new(
                        "PRODUCER_RECEIPT_CHANGED",
                        "retirement must confirm the current producer receipt",
                    ));
                }
                (producer_id.clone(), false, None)
            }
        };
        let mut retired_batches = prior.map_or(0, |slot| slot.retired_batches.get());
        if let ProducerSlotAction::Retire { last_sequence, .. } = &request.action {
            retired_batches = retired_batches
                .checked_add(last_sequence.get())
                .ok_or_else(|| {
                    Error::new(
                        "COUNTER_OVERFLOW",
                        "retired producer batch counter exhausted",
                    )
                })?;
        }
        let record = ProducerSlotPayload {
            payload_version: VERSION.into(),
            semantic_version: VERSION.into(),
            adopted: matches!(request.action, ProducerSlotAction::Adopt { .. })
                || prior.is_some_and(|slot| slot.adopted),
            retired_batches: DecimalU64::new(retired_batches),
            receipt: ProducerSlotReceipt {
                key,
                operation_id: request.operation_id.clone(),
                producer_id: producer_id.clone(),
                commit: DecimalU64::new(commit),
                active,
            },
            request,
        };
        budget.reserve_bytes(super::memory::slot_record_bytes(&record).saturating_mul(2))?;
        let engine = self.database.prepare_policy(
            &Batch::default(),
            &self.core_limits(&budget, recovery),
            recovery,
        )?;
        budget.reserve_bytes(engine.receipt().staged_bytes_estimate)?;
        budget.charge(engine.receipt().work_units)?;
        let mut slots = self.slots.as_ref().clone();
        slots.insert(key.slot, Arc::new(record.clone()));
        let mut producers = self.producers.clone();
        if let Some(producer) = replacement {
            producers.insert(producer_id, producer);
        } else if !active {
            producers.remove(&producer_id);
        }
        self.finish_with_slots(
            EngineCandidate::Data(engine),
            Arc::new(Transition::ProducerSlot(Box::new(record))),
            self.catalog.clone(),
            producers,
            Arc::new(slots),
            budget,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producer_slot_history_and_reuse_refuse_overflow() {
        let producer = Id::new("11111111-1111-4111-8111-111111111111").unwrap();
        let operation = Id::new("11111111-1111-4111-8111-111111111112").unwrap();
        let generation = u64::MAX / 2 + 1;
        let key = ProducerSlotKey {
            slot: 1,
            generation: DecimalU64::new(generation),
        };
        let action = ProducerSlotAction::Activate {
            producer_id: producer.clone(),
            definition: RegistrationDefinition {
                label: "writer".into(),
            },
        };
        let mut record = ProducerSlotPayload {
            payload_version: VERSION.into(),
            semantic_version: VERSION.into(),
            adopted: false,
            retired_batches: DecimalU64::new(0),
            request: ProducerSlotRequest {
                key,
                operation_id: operation.clone(),
                expected_commit: DecimalU64::new(u64::MAX - 1),
                action: action.clone(),
            },
            receipt: ProducerSlotReceipt {
                key,
                operation_id: operation,
                producer_id: producer,
                commit: DecimalU64::new(u64::MAX),
                active: true,
            },
        };
        assert_eq!(record.omitted_commits(), Some(u64::MAX - 1));
        record.validate().unwrap();
        record.retired_batches = DecimalU64::new(2);
        assert_eq!(record.omitted_commits(), None);
        assert!(record.validate().is_err());

        // A normal engine reaches its commit ceiling before its generation
        // ceiling. Inject the latter to exercise the separate reuse guard.
        record.receipt.active = false;
        let key = ProducerSlotKey {
            slot: 1,
            generation: DecimalU64::new(u64::MAX),
        };
        record.receipt.key = key;
        let mut state = DurableState::new(crate::limits::Limits::default());
        Arc::make_mut(&mut state.slots).insert(key.slot, Arc::new(record));
        let error = state
            .prepare_producer_slot(ProducerSlotRequest {
                key,
                operation_id: Id::new("11111111-1111-4111-8111-111111111113").unwrap(),
                expected_commit: DecimalU64::new(0),
                action,
            })
            .unwrap_err();
        assert_eq!(error.code, "COUNTER_OVERFLOW");
        assert_eq!(state.commit(), 0);
    }
}
