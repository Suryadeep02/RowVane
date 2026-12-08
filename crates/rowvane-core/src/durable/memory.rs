//! Protective owned-allocation estimates; shared immutable bodies are counted
//! once per published state, not again for every Arc copied during preparation.
use super::{
    producer::{Latest, Producer},
    producer_slot::ProducerSlots,
    *,
};
use crate::database::{Mutation, NormalizedChange};
use std::{collections::BTreeMap, mem::size_of, sync::Arc};
pub(super) fn request(request: &Request) -> u64 {
    request
        .operations
        .iter()
        .map(|operation| match operation {
            Mutation::Insert { table_id, row } | Mutation::Upsert { table_id, row } => {
                crate::memory::row(row).saturating_add(table_id.capacity() as u64)
            }
            Mutation::Delete { table_id, key } => {
                crate::memory::value(key).saturating_add(table_id.capacity() as u64)
            }
        })
        .fold(
            (size_of::<Request>()
                + request.operations.capacity() * size_of::<Mutation>()
                + request.schema_versions.len() * 128) as u64,
            u64::saturating_add,
        )
}
pub(super) fn changes(changes: &[NormalizedChange]) -> u64 {
    changes
        .iter()
        .map(|c| {
            let images = c
                .before
                .iter()
                .chain(c.after.iter())
                .map(crate::memory::row)
                .fold(0, u64::saturating_add);
            images
                .saturating_add(crate::memory::value(&c.key))
                .saturating_add((c.table_id.len() + size_of::<Change>()) as u64)
        })
        .fold(0, u64::saturating_add)
}
fn view_definition(definition: &ViewDefinition) -> u64 {
    let mut bytes = (definition.name.as_str().len()
        + definition.sql.capacity()
        + definition.plan_semantic_version.capacity()
        + definition.bound_table_ids.capacity() * size_of::<Id>()
        + definition.bound_table_ids.len() * 36
        + definition.output_schema.capacity() * size_of::<ResultColumn>())
        as u64;
    for column in &definition.output_schema {
        bytes = bytes.saturating_add(column.name.as_str().len() as u64);
    }
    bytes
}
pub(super) fn lifecycle_request(request: &ViewLifecycleRequest) -> u64 {
    match request {
        ViewLifecycleRequest::Build(request) => {
            (request.sql.capacity() + request.name.as_str().len() + 2 * 36) as u64
        }
        ViewLifecycleRequest::Replace(request) => (request.sql.capacity() + 2 * 36) as u64,
    }
}
pub(super) fn transition(t: &Transition) -> u64 {
    let extra = match t {
        Transition::Catalog(p) => {
            let definition = match &p.definition {
                CatalogDefinition::Table(d) => {
                    let mut bytes = (d.name.as_str().len()
                        + 36
                        + d.columns.capacity() * size_of::<StoredColumn>())
                        as u64;
                    for c in &d.columns {
                        bytes = bytes.saturating_add((36 + c.name.as_str().len()) as u64);
                    }
                    bytes
                }
                CatalogDefinition::View(d) => view_definition(d),
            };
            definition.saturating_add(
                (p.payload_version.capacity() + p.semantic_version.capacity() + 36) as u64,
            )
        }
        Transition::ProducerRegistration(p) => {
            (p.definition.label.capacity()
                + p.payload_version.capacity()
                + p.semantic_version.capacity()
                + 36) as u64
        }
        Transition::ProducerSlot(p) => slot_record_bytes(p),
        Transition::SourceRegistration(_) => 384,
        Transition::SourceBatch(p) => super::source::batch_payload_bytes(p),
        Transition::SourceControl(payload) => super::source_control::payload_bytes(payload),
        Transition::RollingClock(_) => super::rolling_clock::CLOCK_BYTES,
        Transition::SchemaMigration(payload) => super::migration::payload_bytes(payload),
        Transition::DataBatch(p) => {
            let mut bytes = request(&p.request).saturating_add(
                (p.changes.capacity() * size_of::<Change>()
                    + p.request_sha256.capacity()
                    + p.payload_version.capacity()
                    + p.semantic_version.capacity()
                    + 36) as u64,
            );
            for c in &p.changes {
                bytes = bytes
                    .saturating_add(crate::memory::value(&c.key))
                    .saturating_add(36);
                for r in c.before.iter().chain(c.after.iter()) {
                    bytes = bytes.saturating_add(crate::memory::row(r));
                }
            }
            bytes
        }
        Transition::ViewLifecycle(p) => view_definition(&p.definition)
            .saturating_add(lifecycle_request(&p.request))
            .saturating_add(
                (size_of::<ViewLifecyclePayload>()
                    + p.payload_version.capacity()
                    + p.semantic_version.capacity()
                    + p.request_sha256.capacity()
                    + 2 * 36) as u64,
            ),
    };
    extra.saturating_add((size_of::<Transition>() + 32) as u64)
}
pub(super) fn slot_record_bytes(slot: &ProducerSlotPayload) -> u64 {
    let action = match &slot.request.action {
        ProducerSlotAction::Adopt { .. } => 36,
        ProducerSlotAction::Activate { definition, .. } => 36 + definition.label.capacity(),
        ProducerSlotAction::Retire {
            last_request_sha256,
            ..
        } => last_request_sha256.as_ref().map_or(0, String::capacity),
    };
    (size_of::<ProducerSlotPayload>()
        + 3 * 36
        + slot.payload_version.capacity()
        + slot.semantic_version.capacity()
        + action
        + 32) as u64
}
pub(super) fn metadata_bytes(
    catalog: &BTreeMap<Id, Arc<Transition>>,
    replacements: &BTreeMap<Id, Arc<Transition>>,
    producers: &BTreeMap<Id, Arc<Producer>>,
    slots: &ProducerSlots,
) -> u64 {
    let mut bytes = (size_of::<DurableState>()
        - crate::database::Database::DISK_STATE_FIELDS_BYTES
        - size_of::<u64>()
        + (catalog.len() + replacements.len() + producers.len())
            * (size_of::<(Id, Arc<Transition>)>() + 36 + 80)) as u64;
    for record in catalog.values().chain(replacements.values()) {
        bytes = bytes.saturating_add(transition(record));
    }
    for producer in producers.values() {
        bytes = bytes
            .saturating_add(transition(&producer.registration))
            .saturating_add((size_of::<Producer>() + 32) as u64);
        if let Some(Latest {
            bytes: request,
            sha256,
            ..
        }) = &producer.latest
        {
            bytes = bytes
                .saturating_add(request.len() as u64)
                .saturating_add((sha256.capacity() + 32) as u64);
        }
    }
    for slot in slots.values() {
        bytes = bytes
            .saturating_add(slot_record_bytes(slot))
            .saturating_add(128);
    }
    bytes
}
