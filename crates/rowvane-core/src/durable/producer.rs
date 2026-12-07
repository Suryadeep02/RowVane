use super::{memory, state::EngineCandidate, *};
use crate::{Error, Result, database::Batch};
use std::sync::Arc;

pub const MAX_PRODUCERS: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProducerStatus {
    pub published_commit: u64,
    pub registration_commit: u64,
    pub high_water_sequence: u64,
    pub latest_request_sha256: Option<String>,
    pub latest_receipt: Option<StableReceipt>,
}
#[derive(Debug)]
pub(super) struct Latest {
    pub bytes: Arc<[u8]>,
    pub sha256: String,
    pub receipt: StableReceipt,
}
#[derive(Debug)]
pub(super) struct Producer {
    pub registration: Arc<Transition>,
    pub high_water: u64,
    pub latest: Option<Latest>,
}
impl Producer {
    pub(super) fn registration(&self) -> &ProducerPayload {
        let Transition::ProducerRegistration(record) = self.registration.as_ref() else {
            unreachable!("producer owns only registration records")
        };
        record
    }
}
impl DurableState {
    pub(crate) fn producer_count(&self) -> usize {
        self.producers.len()
    }

    pub(crate) fn producer_label(&self, id: &Id) -> Option<&str> {
        self.producers
            .get(id)
            .map(|producer| producer.registration().definition.label.as_str())
    }

    pub(crate) fn producer_labels(&self) -> impl Iterator<Item = (&Id, &str)> {
        self.producers
            .iter()
            .map(|(id, producer)| (id, producer.registration().definition.label.as_str()))
    }

    pub fn producer_status(&self, id: &Id) -> Result<ProducerStatus> {
        let p = self
            .producers
            .get(id)
            .ok_or_else(|| Error::new("UNKNOWN_PRODUCER", "producer is not registered"))?;
        Ok(ProducerStatus {
            published_commit: self.commit(),
            registration_commit: p.registration().receipt.registration_commit.get(),
            high_water_sequence: p.high_water,
            latest_request_sha256: p.latest.as_ref().map(|l| l.sha256.clone()),
            latest_receipt: p.latest.as_ref().map(|l| l.receipt.clone()),
        })
    }
    pub fn prepare_producer(
        &self,
        id: Id,
        definition: RegistrationDefinition,
    ) -> Result<DurablePreparation> {
        self.prepare_producer_mode(id, definition, false)
    }
    pub(super) fn prepare_producer_mode(
        &self,
        id: Id,
        definition: RegistrationDefinition,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        if let Some(producer) = self.producers.get(&id) {
            if producer.registration().definition == definition {
                return Ok(DurablePreparation::Existing(DurableReceipt::Producer(
                    producer.registration().receipt.clone(),
                )));
            }
            return Err(Error::new(
                "PRODUCER_CONFLICT",
                "producer has a different immutable registration definition",
            ));
        }
        if !recovery && self.producer_count() >= MAX_PRODUCERS {
            return Err(Error::new(
                "PRODUCER_LIMIT",
                "all producer slots are allocated",
            ));
        }
        let commit = self
            .commit()
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let transition = Transition::ProducerRegistration(ProducerPayload {
            payload_version: "1".into(),
            semantic_version: "1".into(),
            producer_id: id.clone(),
            definition,
            receipt: RegistrationReceipt {
                registration_commit: DecimalU64::new(commit),
            },
        });
        transition.validate()?;
        let mut budget = self.budget(recovery)?;
        budget.reserve_bytes(
            memory::transition(&transition)
                .saturating_add((std::mem::size_of::<Producer>() + 36 + 128) as u64),
        )?;
        let engine = self.database.prepare_policy(
            &Batch::default(),
            &self.core_limits(&budget, recovery),
            recovery,
        )?;
        budget.reserve_bytes(engine.receipt().staged_bytes_estimate)?;
        budget.charge(engine.receipt().work_units)?;
        let transition = Arc::new(transition);
        let mut producers = self.producers.clone();
        producers.insert(
            id,
            Arc::new(Producer {
                registration: transition.clone(),
                high_water: 0,
                latest: None,
            }),
        );
        self.finish(
            EngineCandidate::Data(engine),
            transition,
            self.catalog.clone(),
            producers,
            budget,
        )
    }
}
