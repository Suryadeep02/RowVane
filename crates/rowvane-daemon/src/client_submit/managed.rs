use super::{Client, Cut, State, Status, files::ClientFiles, http, not_registered, reconcile};
use crate::{
    client_submit::{is_digest, open_private_directory, read_session, same_live_session},
    session,
};
use rowvane_core::{
    Error, Result,
    durable::{
        DecimalU64, Id, MAX_PRODUCERS, ProducerSlotAction, ProducerSlotKey, ProducerSlotReceipt,
        ProducerSlotRequest, RegistrationDefinition,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, ffi::OsStr, path::Path};

const LABEL: &str = "RowVane CLI";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ManagedClient {
    pub(super) key: ProducerSlotKey,
    phase: Lifecycle,
    #[serde(skip_serializing_if = "Option::is_none")]
    activation_receipt: Option<ProducerSlotReceipt>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Lifecycle {
    Activating { operation: ProducerSlotRequest },
    Active,
    Retiring { operation: ProducerSlotRequest },
    Retired { receipt: ProducerSlotReceipt },
}

impl ManagedClient {
    pub(super) fn valid(&self, state: &State) -> bool {
        if !valid_key(self.key) {
            return false;
        }
        if let Lifecycle::Activating { operation } = &self.phase {
            return !state.registered
                && self.activation_receipt.is_none()
                && operation.key == self.key
                && operation.expected_commit == state.published_commit
                && matches!(&operation.action, ProducerSlotAction::Activate { producer_id, definition }
                    if producer_id == &state.producer_id && definition.label == LABEL);
        }
        let Some(activation) = &self.activation_receipt else {
            return false;
        };
        if !state.registered || !valid_receipt(activation, state, self.key, true) {
            return false;
        }
        match &self.phase {
            Lifecycle::Active => true,
            Lifecycle::Retiring { operation } => {
                let (sequence, digest) = final_cursor(state);
                state.pending.is_none()
                    && operation.key == self.key
                    && operation.expected_commit == state.published_commit
                    && matches!(&operation.action, ProducerSlotAction::Retire{ last_sequence, last_request_sha256 }
                        if *last_sequence == sequence && last_request_sha256.as_ref() == digest)
            }
            Lifecycle::Retired { receipt } => {
                state.pending.is_none()
                    && receipt.commit > activation.commit
                    && valid_receipt(receipt, state, self.key, false)
            }
            Lifecycle::Activating { .. } => false,
        }
    }

    pub(super) fn require_active(&self) -> Result<()> {
        match self.phase {
            Lifecycle::Active => Ok(()),
            Lifecycle::Retired { .. } => Err(Error::new(
                "CLIENT_RETIRED",
                "register the next slot generation in a new client directory",
            )),
            Lifecycle::Activating { .. } => Err(Error::new(
                "CLIENT_ACTIVATION_PENDING",
                "retry register-client with the saved slot and generation",
            )),
            Lifecycle::Retiring { .. } => Err(Error::new(
                "CLIENT_RETIREMENT_PENDING",
                "retry retire-client to resolve the saved operation",
            )),
        }
    }

    pub(super) fn local_observation(&self) -> Option<(&'static str, Option<&ProducerSlotReceipt>)> {
        match &self.phase {
            Lifecycle::Active => None,
            Lifecycle::Activating { .. } => Some(("activation_pending", None)),
            Lifecycle::Retiring { .. } => Some(("retirement_pending", None)),
            Lifecycle::Retired { receipt } => Some(("retired", Some(receipt))),
        }
    }
}

pub(crate) fn parse_slot(slot: &OsStr, generation: &OsStr) -> Result<ProducerSlotKey> {
    let invalid = || {
        Error::new(
            "INVALID_PRODUCER_SLOT",
            "provide a slot from 1 to 64 and a positive generation",
        )
    };
    let slot = positive(slot)
        .and_then(|slot| u8::try_from(slot).ok())
        .ok_or_else(invalid)?;
    let generation = DecimalU64::new(positive(generation).ok_or_else(invalid)?);
    let key = ProducerSlotKey { slot, generation };
    if !valid_key(key) {
        return Err(invalid());
    }
    Ok(key)
}

fn positive(value: &OsStr) -> Option<u64> {
    let value = value.to_str()?;
    let number: u64 = value.parse().ok()?;
    (number != 0 && number.to_string() == value).then_some(number)
}

fn valid_key(key: ProducerSlotKey) -> bool {
    (1..=MAX_PRODUCERS).contains(&usize::from(key.slot)) && key.generation.get() != 0
}

fn valid_receipt(
    receipt: &ProducerSlotReceipt,
    state: &State,
    key: ProducerSlotKey,
    active: bool,
) -> bool {
    receipt.key == key
        && receipt.producer_id == state.producer_id
        && receipt.active == active
        && receipt.commit.get() != 0
        && receipt.commit <= state.published_commit
}

#[derive(Deserialize, Serialize)]
struct SlotRecord {
    producer_id: Id,
    key: Option<ProducerSlotKey>,
    active: bool,
    gateway_managed: bool,
    high_water_sequence: Option<DecimalU64>,
    latest_request_sha256: Option<String>,
}

#[derive(Deserialize)]
struct Inventory {
    #[serde(flatten)]
    cut: Cut,
    producers: Vec<SlotRecord>,
}

impl Inventory {
    async fn read(client: &Client, status: &Status) -> Result<Self> {
        require_slots(status)?;
        let inventory: Self = client.checked_get("/api/v1/producer-slots").await?;
        let mut slots = BTreeSet::new();
        let mut ids = BTreeSet::new();
        if inventory.cut.instance_id != status.cut.instance_id
            || inventory.cut.published_commit < status.cut.published_commit
            || inventory.producers.len() > MAX_PRODUCERS
            || !inventory.producers.iter().all(|entry| {
                ids.insert(&entry.producer_id)
                    && match entry.key {
                        Some(key) => {
                            valid_key(key) && !entry.gateway_managed && slots.insert(key.slot)
                        }
                        None => entry.active,
                    }
                    && match (
                        entry.active,
                        entry.high_water_sequence,
                        entry.latest_request_sha256.as_deref(),
                    ) {
                        (false, None, None) => true,
                        (true, Some(sequence), None) => sequence.get() == 0,
                        (true, Some(sequence), Some(digest)) => {
                            sequence.get() != 0 && is_digest(digest)
                        }
                        _ => false,
                    }
            })
        {
            return Err(http::protocol());
        }
        Ok(inventory)
    }

    fn available_producer(&self, target: ProducerSlotKey) -> Result<Option<Id>> {
        let recorded = self
            .producers
            .iter()
            .find(|entry| entry.key.is_some_and(|key| key.slot == target.slot));
        let next = match recorded {
            None if self.producers.len() == MAX_PRODUCERS => {
                return Err(Error::new(
                    "PRODUCER_LIMIT",
                    "all producer identities are allocated",
                ));
            }
            None => Some(1),
            Some(entry) if !entry.active => entry
                .key
                .and_then(|key| key.generation.get().checked_add(1)),
            _ => None,
        };
        if next != Some(target.generation.get()) {
            return Err(Error::new(
                "CLIENT_SLOT_SELECTION",
                "choose an unallocated slot or the next generation of a retired slot",
            ));
        }
        Ok(recorded.map(|entry| entry.producer_id.clone()))
    }
}

fn require_slots(status: &Status) -> Result<()> {
    if status.api_major != 1
        || !status
            .capabilities
            .iter()
            .any(|name| name == "producer_slots")
    {
        return Err(Error::new(
            "PRODUCER_SLOTS_UNAVAILABLE",
            "the live daemon does not support managed producer slots",
        ));
    }
    Ok(())
}

pub(super) fn require_identity(status: &Status) -> Result<()> {
    require_slots(status)?;
    if !status
        .capabilities
        .iter()
        .any(|capability| capability == "producer_slot_identity")
    {
        return Err(Error::new(
            "PRODUCER_SLOTS_UNAVAILABLE",
            "the live daemon cannot verify managed producer identity",
        ));
    }
    Ok(())
}

pub(crate) async fn list_producer_slots(runtime: &Path) -> Result<Value> {
    let anchored = open_private_directory(runtime)?;
    let client = Client::new(read_session(&anchored)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    let inventory = Inventory::read(&client, &status).await?;
    if !same_live_session(runtime, &anchored, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed while listing producer slots",
        ));
    }
    let unallocated = MAX_PRODUCERS - inventory.producers.len();
    let slots = inventory
        .producers
        .into_iter()
        .filter(|entry| entry.key.is_some())
        .collect::<Vec<_>>();
    Ok(json!({
        "instance_id":inventory.cut.instance_id, "run_id":client.run_id,
        "published_commit":inventory.cut.published_commit, "authority_epoch":status.authority_epoch,
        "capacity":MAX_PRODUCERS, "unallocated_capacity":unallocated, "slots":slots,
    }))
}

pub(super) async fn register(
    client: &Client,
    status: &Status,
    files: &ClientFiles,
    state: Option<State>,
    key: ProducerSlotKey,
) -> Result<Value> {
    require_identity(status)?;
    let mut state = match state {
        Some(state) if state.key() == Some(key) => state,
        Some(_) => {
            return Err(Error::new(
                "CLIENT_SLOT_SELECTION",
                "the client directory already belongs to a different producer",
            ));
        }
        None => {
            let inventory = Inventory::read(client, status).await?;
            let producer_id = match inventory.available_producer(key)? {
                Some(producer) => producer,
                None => new_id()?,
            };
            let published_commit = inventory.cut.published_commit;
            let operation = ProducerSlotRequest {
                key,
                operation_id: new_id()?,
                expected_commit: published_commit,
                action: ProducerSlotAction::Activate {
                    producer_id: producer_id.clone(),
                    definition: RegistrationDefinition {
                        label: LABEL.into(),
                    },
                },
            };
            let state = State {
                version: 2,
                instance_id: status.cut.instance_id.clone(),
                authority_epoch: status.authority_epoch.clone(),
                producer_id,
                published_commit,
                registered: false,
                confirmed: None,
                pending: None,
                managed: Some(ManagedClient {
                    key,
                    phase: Lifecycle::Activating { operation },
                    activation_receipt: None,
                }),
            };
            files.save(&state)?;
            state
        }
    };
    let managed = state.managed.as_ref().ok_or_else(reconcile)?;
    if let Lifecycle::Activating { operation } = &managed.phase {
        let operation = operation.clone();
        return finish_lifecycle(client, files, &mut state, operation).await;
    }
    managed.require_active()?;
    if state.pending.is_some() {
        return Err(pending());
    }
    let observed = state.producer(client).await?;
    if !state.matches_confirmed(&observed) {
        return Err(reconcile());
    }
    let receipt = managed.activation_receipt.as_ref().ok_or_else(reconcile)?;
    Ok(lifecycle_document(
        &state,
        observed.cut.published_commit,
        receipt,
    ))
}

pub(super) async fn retire(
    client: &Client,
    status: &Status,
    files: &ClientFiles,
    state: Option<State>,
) -> Result<Value> {
    require_identity(status)?;
    let mut state = state.ok_or_else(not_registered)?;
    let managed = state.managed.as_ref().ok_or_else(|| {
        Error::new(
            "CLIENT_SLOT_SELECTION",
            "retire-client requires a managed producer slot",
        )
    })?;
    if state.pending.is_some() {
        return Err(pending());
    }
    match &managed.phase {
        Lifecycle::Retired { receipt } => {
            return Ok(lifecycle_document(
                &state,
                status.cut.published_commit,
                receipt,
            ));
        }
        Lifecycle::Retiring { operation } => {
            let operation = operation.clone();
            return finish_lifecycle(client, files, &mut state, operation).await;
        }
        _ => managed.require_active()?,
    }
    let observed = state.producer(client).await?;
    if !state.matches_confirmed(&observed) {
        return Err(reconcile());
    }
    let (last_sequence, last_request_sha256) = final_cursor(&state);
    let operation = ProducerSlotRequest {
        key: managed.key,
        operation_id: new_id()?,
        expected_commit: observed.cut.published_commit,
        action: ProducerSlotAction::Retire {
            last_sequence,
            last_request_sha256: last_request_sha256.cloned(),
        },
    };
    state.managed.as_mut().ok_or_else(reconcile)?.phase = Lifecycle::Retiring {
        operation: operation.clone(),
    };
    state.published_commit = operation.expected_commit;
    files.save(&state)?;
    finish_lifecycle(client, files, &mut state, operation).await
}

fn final_cursor(state: &State) -> (DecimalU64, Option<&String>) {
    (
        state.high_water(),
        state.confirmed.as_ref().map(|receipt| &receipt.sha256),
    )
}

#[derive(Deserialize)]
struct LifecycleReply {
    #[serde(flatten)]
    cut: Cut,
    commit_id: DecimalU64,
    outcome: String,
    receipt: ProducerSlotReceipt,
}

async fn finish_lifecycle(
    client: &Client,
    files: &ClientFiles,
    state: &mut State,
    mut operation: ProducerSlotRequest,
) -> Result<Value> {
    let reply = match post_lifecycle(client, &operation).await {
        Err(error) if error.code == "CONFLICT" => {
            let commit = refresh_lifecycle_cut(client, state, &operation).await?;
            if commit <= operation.expected_commit {
                return Err(error);
            }
            operation.operation_id = new_id()?;
            operation.expected_commit = commit;
            state.published_commit = commit;
            let managed = state.managed.as_mut().ok_or_else(reconcile)?;
            managed.phase = match operation.action {
                ProducerSlotAction::Activate { .. } => Lifecycle::Activating {
                    operation: operation.clone(),
                },
                ProducerSlotAction::Retire { .. } => Lifecycle::Retiring {
                    operation: operation.clone(),
                },
                ProducerSlotAction::Adopt { .. } => return Err(reconcile()),
            };
            files.save(state)?;
            post_lifecycle(client, &operation).await?
        }
        result => result?,
    };
    state.verify_cut(&reply.cut)?;
    let active = matches!(operation.action, ProducerSlotAction::Activate { .. });
    let receipt = reply.receipt;
    if reply.outcome != "committed"
        || receipt.operation_id != operation.operation_id
        || receipt.commit != reply.commit_id
        || receipt.commit > reply.cut.published_commit
        || operation.expected_commit.get().checked_add(1) != Some(receipt.commit.get())
        || receipt.key != operation.key
        || receipt.producer_id != state.producer_id
        || receipt.active != active
    {
        return Err(reconcile());
    }
    let managed = state.managed.as_mut().ok_or_else(reconcile)?;
    if active {
        managed.activation_receipt = Some(receipt.clone());
        managed.phase = Lifecycle::Active;
        state.registered = true;
    } else {
        managed.phase = Lifecycle::Retired {
            receipt: receipt.clone(),
        };
    }
    state.published_commit = reply.cut.published_commit;
    files.save(state)?;
    Ok(lifecycle_document(
        state,
        reply.cut.published_commit,
        &receipt,
    ))
}

async fn post_lifecycle(
    client: &Client,
    operation: &ProducerSlotRequest,
) -> Result<LifecycleReply> {
    let body = serde_json::to_value(operation).map_err(|_| http::protocol())?;
    client.checked_post("/api/v1/producer-slots", &body).await
}

async fn refresh_lifecycle_cut(
    client: &Client,
    state: &State,
    operation: &ProducerSlotRequest,
) -> Result<DecimalU64> {
    let status: Status = client.checked_get("/api/v1/status").await?;
    state.verify(&status)?;
    require_identity(&status)?;
    if status.lifecycle != "ready" {
        return Err(Error::new(
            "NOT_READY",
            "the engine is not ready to change producer slots",
        ));
    }
    match &operation.action {
        ProducerSlotAction::Activate { .. } => {
            // A vacant predecessor rules out any published activation at the target generation.
            let inventory = Inventory::read(client, &status).await?;
            if inventory
                .available_producer(operation.key)?
                .is_some_and(|owner| owner != state.producer_id)
            {
                return Err(reconcile());
            }
            Ok(inventory.cut.published_commit)
        }
        ProducerSlotAction::Retire { .. } => {
            // The same active generation and cursor rule out any published retirement.
            let observed = state.producer(client).await?;
            if observed.cut.published_commit < status.cut.published_commit
                || !state.matches_confirmed(&observed)
            {
                return Err(reconcile());
            }
            Ok(observed.cut.published_commit)
        }
        ProducerSlotAction::Adopt { .. } => Err(reconcile()),
    }
}

fn lifecycle_document(
    state: &State,
    published_commit: DecimalU64,
    receipt: &ProducerSlotReceipt,
) -> Value {
    json!({"instance_id":state.instance_id,"producer_id":state.producer_id,
        "published_commit":published_commit,"key":receipt.key,"receipt":receipt})
}

fn new_id() -> Result<Id> {
    Id::new(&session::random_id().map_err(|_| super::files::storage())?)
}

fn pending() -> Error {
    Error::new(
        "PENDING_REQUEST",
        "resolve the saved transaction before changing the producer slot",
    )
}
