use super::{
    GatewayDirectory, WorkspaceRestore,
    cold::{ClientReceipts, GatewayCapture, client_observations},
    ledger::{
        Assignment, Client, ClientKey, Delivery, DeliveryState, EnginePosition, Ledger,
        ReapplicationDelivery, Receipt, Submission,
    },
    workspace_decisions::{MAX_DECISIONS, ReviewedReapplication},
    workspace_release::open_active_gateway,
};
use crate::api::decode;
use hyper::Method;
use rowvane_core::{
    Error, Result,
    database::Mutation,
    durable::{
        DELIVERY_PRODUCER_LABEL_PREFIX, DecimalU64, DurableReceipt, Id, ProducerStatus,
        RegistrationDefinition, Request, delivery_producer_label_matches,
    },
    storage::{CommitOutcome, EngineStore, StoreLifecycle},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub(crate) enum GatewayRoute {
    Register,
    Inventory,
    SlotInventory,
    Client(u32),
    RetireClient(u32),
    ActivateClient(u32),
    Submit(u32),
    Lookup(u32),
    Fence(u32),
    Acknowledge(u32),
    ReapplicationChoices,
    ReapplicationInspection(u32),
    Reapply(u32),
}

impl GatewayRoute {
    pub(crate) fn parse(method: &Method, path: &str) -> Option<Self> {
        if method == Method::GET {
            if path == "/api/v1/workspace/reapplications" {
                return Some(Self::ReapplicationChoices);
            }
            if let Some(number) = path.strip_prefix("/api/v1/workspace/reapplications/") {
                let review: u32 = number.parse().ok()?;
                if (1..=MAX_DECISIONS as u32).contains(&review) && review.to_string() == number {
                    return Some(Self::ReapplicationInspection(review));
                }
                return None;
            }
        }
        if method == Method::GET && path == "/api/v1/client-slots" {
            return Some(Self::SlotInventory);
        }
        if path == "/api/v1/clients" {
            return match *method {
                Method::GET => Some(Self::Inventory),
                Method::POST => Some(Self::Register),
                _ => None,
            };
        }
        let rest = path.strip_prefix("/api/v1/clients/")?;
        let (raw, action) = rest.split_once('/').unwrap_or((rest, ""));
        let slot: u32 = raw.parse().ok()?;
        if slot == 0 || slot.to_string() != raw {
            return None;
        }
        match (method, action) {
            (&Method::GET, "") => Some(Self::Client(slot)),
            (&Method::POST, "retire") => Some(Self::RetireClient(slot)),
            (&Method::POST, "activate") => Some(Self::ActivateClient(slot)),
            (&Method::POST, "submissions") => Some(Self::Submit(slot)),
            (&Method::POST, "reapply") => Some(Self::Reapply(slot)),
            (&Method::POST, "lookup") => Some(Self::Lookup(slot)),
            (&Method::POST, "resolve-or-fence") => Some(Self::Fence(slot)),
            (&Method::POST, "acknowledgements") => Some(Self::Acknowledge(slot)),
            _ => None,
        }
    }

    pub(crate) fn writes(&self) -> bool {
        matches!(
            self,
            Self::Register
                | Self::RetireClient(_)
                | Self::ActivateClient(_)
                | Self::Submit(_)
                | Self::Reapply(_)
                | Self::Fence(_)
                | Self::Acknowledge(_)
        )
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct GatewayStatus {
    pub(crate) producer_id: Id,
    pub(crate) health: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_position: Option<RestorePosition>,
}

#[derive(Clone, Serialize)]
struct RestorePosition {
    registration_commit: DecimalU64,
    engine_high_water: DecimalU64,
    ledger_high_water: DecimalU64,
    ledger_receipt_commit: Option<DecimalU64>,
}

pub(crate) struct Gateway {
    ledger: Ledger,
    producer: Id,
    faulted: bool,
    restore_position: Option<RestorePosition>,
    reapplications: Vec<ReviewedReapplication>,
}

impl Gateway {
    #[cfg(test)]
    fn open(path: &std::path::Path, store: &mut EngineStore) -> Result<Self> {
        let directory = GatewayDirectory::open(path)
            .map_err(|_| Error::new("GATEWAY_STORAGE", "cannot open gateway directory"))?;
        Self::open_bound(&directory, store, None)
    }

    pub(crate) fn open_bound(
        directory: &GatewayDirectory,
        store: &mut EngineStore,
        restored: Option<&WorkspaceRestore>,
    ) -> Result<Self> {
        let known = {
            let mut managed = store
                .producer_labels()
                .filter(|(id, label)| Self::owns_label(id, label));
            let first = managed.next().map(|(id, _)| id.clone());
            if managed.next().is_some() {
                return Err(engine_mismatch());
            }
            first
        };
        if let Some(authority) = store.write_authority() {
            let restored = restored.ok_or_else(engine_mismatch)?;
            let (ledger, reapplications) =
                open_active_gateway(directory, store, restored, authority)?;
            return Ok(Self {
                ledger,
                producer: restored.backup.gateway.producer_id.clone(),
                faulted: false,
                restore_position: None,
                reapplications,
            });
        }
        if let Some(restored) = restored {
            let captured = &restored.backup.gateway;
            if !store
                .restore_status()
                .is_some_and(|guard| restored.backup.engine.matches_restore(guard))
                || known.as_ref() != Some(&captured.producer_id)
            {
                return Err(engine_mismatch());
            }
            let (ledger, _) = open_guarded_ledger(
                directory,
                store.instance_id(),
                captured,
                &store.producer_status(&captured.producer_id)?,
                store.options().workspace_key.clone(),
            )?;
            return Ok(Self {
                ledger,
                producer: captured.producer_id.clone(),
                faulted: false,
                restore_position: Some(RestorePosition {
                    registration_commit: captured.registration_commit,
                    engine_high_water: captured.engine_high_water,
                    ledger_high_water: captured.ledger_high_water,
                    ledger_receipt_commit: captured.ledger_receipt.as_ref().map(|r| r.commit),
                }),
                reapplications: Vec::new(),
            });
        }
        let mut ledger = Ledger::open_for_key(
            directory,
            store.instance_id(),
            known.as_ref(),
            None,
            store.options().workspace_key.clone(),
        )?;
        let position = ledger.producer_position()?;
        let producer = position.producer.clone();
        if store.lifecycle() == StoreLifecycle::Ready {
            if store
                .producer_label(&producer)
                .is_some_and(|label| !Self::owns_label(&producer, label))
            {
                return Err(engine_mismatch());
            }
            let engine = match store.producer_status(&producer) {
                Ok(engine) => engine,
                Err(error)
                    if error.code == "UNKNOWN_PRODUCER"
                        && position.high_water == 0
                        && position.registration_commit.is_none() =>
                {
                    match store.register_producer(
                        producer.clone(),
                        RegistrationDefinition {
                            label: format!("{DELIVERY_PRODUCER_LABEL_PREFIX}{}", producer.as_str()),
                        },
                    ) {
                        CommitOutcome::Committed(DurableReceipt::Producer(_)) => {}
                        CommitOutcome::Committed(_) => return Err(engine_mismatch()),
                        CommitOutcome::Rejected(error) | CommitOutcome::Unknown(error) => {
                            return Err(error);
                        }
                    }
                    store.producer_status(&producer)?
                }
                Err(error) if error.code == "UNKNOWN_PRODUCER" => return Err(engine_mismatch()),
                Err(error) => return Err(error),
            };
            verify_engine_position(&ledger, &position, &engine)?;
            ledger.migrate_after_binding(directory)?;
            ledger.record_registration(engine.registration_commit)?;
        }
        Ok(Self {
            ledger,
            producer,
            faulted: false,
            restore_position: None,
            reapplications: Vec::new(),
        })
    }

    pub(crate) fn producer(&self) -> &Id {
        &self.producer
    }

    pub(crate) fn owns_label(producer: &Id, label: &str) -> bool {
        delivery_producer_label_matches(producer, label)
    }

    pub(crate) fn status(&self, lifecycle: StoreLifecycle) -> GatewayStatus {
        let health = match (self.faulted, lifecycle) {
            (_, StoreLifecycle::ReconciliationRequired) => "reconciliation_required",
            (true, _) | (_, StoreLifecycle::Faulted) => "faulted",
            (false, StoreLifecycle::Ready) => "ready",
        };
        GatewayStatus {
            producer_id: self.producer.clone(),
            health,
            restore_position: self.restore_position.clone(),
        }
    }

    pub(crate) fn execute(
        &mut self,
        route: GatewayRoute,
        body: &[u8],
        lifecycle: StoreLifecycle,
    ) -> Result<Value> {
        if route.writes() {
            if lifecycle == StoreLifecycle::ReconciliationRequired {
                return Err(Error::new(
                    "RESTORE_RECONCILIATION_REQUIRED",
                    "the restored engine requires reconciliation before writes",
                ));
            }
            if self.faulted || lifecycle == StoreLifecycle::Faulted {
                return Err(Error::new(
                    "GATEWAY_FAULTED",
                    "gateway delivery requires recovery",
                ));
            }
        }
        let result = self.execute_inner(route, body);
        if result
            .as_ref()
            .is_err_and(|error| matches!(error.code.as_str(), "GATEWAY_STORAGE" | "GATEWAY_FORMAT"))
        {
            self.faulted = true;
        }
        result
    }

    fn execute_inner(&mut self, route: GatewayRoute, body: &[u8]) -> Result<Value> {
        match route {
            GatewayRoute::Register => {
                let input: RegisterInput = decode(body)?;
                let client = self.ledger.register(&input.operation_id, &input.label)?;
                let (client, latest) = self.ledger.inspect_client(client.key.slot)?;
                Ok(client_document(client, latest))
            }
            GatewayRoute::Inventory => Ok(json!({"clients": self.ledger.inventory()?.into_iter()
                .map(|(client, latest)| client_document(client, latest)).collect::<Vec<_>>()})),
            GatewayRoute::SlotInventory => {
                Ok(json!({"slots": self.ledger.client_slots()?.into_iter()
                .map(|(slot, latest)| {
                    let mut document = client_document(slot.client, latest);
                    document["active"] = json!(slot.retirement_id.is_none());
                    document["retirement_operation_id"] = json!(slot.retirement_id);
                    document
                }).collect::<Vec<_>>()}))
            }
            GatewayRoute::Client(slot) => {
                let (client, latest) = self.ledger.inspect_client(slot)?;
                Ok(client_document(client, latest))
            }
            GatewayRoute::RetireClient(slot) => {
                let input: RetireClientInput = decode(body)?;
                let receipt = self.ledger.retire(
                    ClientKey {
                        slot,
                        generation: input.generation.get(),
                    },
                    &input.operation_id,
                    input.last_sequence.get(),
                    input.last_request_sha256.as_deref(),
                )?;
                Ok(
                    json!({"state": "retired", "slot": receipt.key.slot.to_string(), "generation": receipt.key.generation.to_string(),
                    "operation_id": receipt.operation_id, "last_sequence": receipt.last_sequence.to_string(), "last_request_sha256": receipt.last_request_sha256}),
                )
            }
            GatewayRoute::ActivateClient(slot) => {
                let input: ActivateClientInput = decode(body)?;
                let client = self.ledger.reuse(
                    ClientKey {
                        slot,
                        generation: input.generation.get(),
                    },
                    &input.operation_id,
                    &input.label,
                )?;
                let (_, latest) = self.ledger.inspect_client(slot)?;
                Ok(client_document(client, latest))
            }
            GatewayRoute::Submit(slot) => {
                let input: SubmissionInput = decode(body)?;
                let (key, request) = input.into_parts(slot);
                self.ledger.admit(&key, &request).map(delivery_document)
            }
            GatewayRoute::ReapplicationChoices => {
                let choices: Result<Vec<Value>> = self
                    .reapplications
                    .iter()
                    .map(|choice| {
                        Ok(json!({
                            "review": choice.review, "submission_id": choice.submission_id,
                            "new_request_sha256": choice.new_request_sha256,
                            "submitted": self.ledger.reapplication_taken(choice.review)?,
                        }))
                    })
                    .collect();
                Ok(json!({"reapplications": choices?}))
            }
            GatewayRoute::ReapplicationInspection(review) => self.inspect_reapplication(review),
            GatewayRoute::Reapply(slot) => {
                let input: ReapplicationInput = decode(body)?;
                let (key, request) = input.submission.into_parts(slot);
                let reviewed = self
                    .reapplications
                    .iter()
                    .find(|choice| choice.review == input.review);
                let Some(reviewed) = reviewed.filter(|choice| {
                    choice.new_request_sha256 == key.sha256 && choice.submission_id != key.id
                }) else {
                    return Err(Error::new(
                        "REAPPLICATION_MISMATCH",
                        "submission needs a fresh identity and the exact reviewed request",
                    ));
                };
                self.ledger
                    .reapply(reviewed, &key, &request)
                    .map(delivery_document)
            }
            GatewayRoute::Lookup(slot)
            | GatewayRoute::Fence(slot)
            | GatewayRoute::Acknowledge(slot) => {
                let input: IdentityInput = decode(body)?;
                let key = input.into_submission(slot);
                match route {
                    GatewayRoute::Lookup(_) => Ok(self.ledger.lookup(&key)?.map(delivery_document)
                        .unwrap_or_else(|| json!({"state":"not_found_at_read","slot":slot.to_string(),
                            "generation":key.client.generation.to_string(),"sequence":key.sequence.to_string(),
                            "submission_id":key.id,"sha256":key.sha256}))),
                    GatewayRoute::Fence(_) => self.ledger.resolve_or_fence(&key).map(delivery_document),
                    _ => self.ledger.acknowledge(&key).map(delivery_document),
                }
            }
        }
    }

    pub(crate) fn drive_one(&mut self, store: &mut EngineStore) -> bool {
        if self.faulted || store.lifecycle() != StoreLifecycle::Ready {
            return false;
        }
        match self.deliver(store) {
            Ok(progress) => progress,
            Err(_) => {
                self.faulted = true;
                false
            }
        }
    }

    pub(crate) fn has_pending_work(&self) -> Result<bool> {
        self.ledger.pending().map(|next| next.is_some())
    }

    fn deliver(&mut self, store: &mut EngineStore) -> Result<bool> {
        let Some(next) = self.ledger.pending()? else {
            return Ok(false);
        };
        let assignment = self.ledger.assign(&next.submission)?;
        let receipt = deliver_assigned(store, &assignment)?;
        self.ledger.record_terminal(&assignment, receipt)?;
        Ok(true)
    }

    fn inspect_reapplication(&self, review: u32) -> Result<Value> {
        let choice = self
            .reapplications
            .iter()
            .find(|choice| choice.review == review)
            .ok_or_else(|| {
                Error::new(
                    "REAPPLICATION_NOT_FOUND",
                    "the requested review is unavailable",
                )
            })?;
        let epoch = self.ledger.authority_epoch().ok_or_else(engine_mismatch)?;
        let (state, replacement, delivery) = match self.ledger.reapplication_delivery(choice)? {
            ReapplicationDelivery::NotSubmitted => ("not_submitted", None, None),
            ReapplicationDelivery::Retained(delivery) => (
                "delivery_retained",
                Some(submission_document(&delivery.submission)),
                Some(delivery_document(delivery)),
            ),
            ReapplicationDelivery::Superseded(submission) => {
                ("superseded", Some(submission_document(&submission)), None)
            }
        };
        Ok(
            json!({"review":review,"submission_id":choice.submission_id,"new_request_sha256":choice.new_request_sha256,
            "authority_epoch":epoch,"state":state,"replacement":replacement,"delivery":delivery}),
        )
    }
}

fn deliver_assigned(store: &mut EngineStore, assigned: &Assignment) -> Result<Receipt> {
    let engine = store.producer_status(&assigned.producer)?;
    if engine.high_water_sequence == assigned.sequence {
        if engine.latest_request_sha256.as_deref() != Some(assigned.submission.sha256.as_str()) {
            return Err(engine_mismatch());
        }
        return engine
            .latest_receipt
            .map(Receipt::Committed)
            .ok_or_else(engine_mismatch);
    }
    if engine.high_water_sequence.checked_add(1) != Some(assigned.sequence) {
        return Err(engine_mismatch());
    }
    match store.submit(
        &assigned.producer,
        assigned.sequence,
        assigned.request.clone(),
    ) {
        CommitOutcome::Committed(DurableReceipt::Data(receipt)) => Ok(Receipt::Committed(receipt)),
        CommitOutcome::Committed(_) => Err(engine_mismatch()),
        CommitOutcome::Unknown(error) => Err(error),
        CommitOutcome::Rejected(error) => {
            if store.lifecycle() != StoreLifecycle::Ready
                || matches!(
                    error.code.as_str(),
                    "SEQUENCE_GAP"
                        | "SEQUENCE_EXPIRED"
                        | "IDEMPOTENCY_CONFLICT"
                        | "UNKNOWN_PRODUCER"
                        | "CHECKPOINT_MAINTENANCE_FAILED"
                        | "WRITER_FAULTED"
                )
            {
                return Err(error);
            }
            Ok(Receipt::Rejected {
                code: error.code.to_owned(),
            })
        }
    }
}

pub(super) fn open_guarded_ledger(
    directory: &GatewayDirectory,
    instance: &Id,
    captured: &GatewayCapture,
    engine: &ProducerStatus,
    key: Option<std::sync::Arc<rowvane_core::privacy::WorkspaceKey>>,
) -> Result<(Ledger, ClientReceipts)> {
    let ledger = Ledger::open_guarded(
        directory,
        instance,
        &captured.producer_id,
        &captured.files,
        key,
    )?;
    let position = ledger.producer_position()?;
    verify_engine_position(&ledger, &position, engine)?;
    let (clients, receipts) = client_observations(&ledger)?;
    if position.registration_commit != Some(captured.registration_commit.get())
        || ledger.authority_epoch() != captured.authority_epoch.as_ref()
        || position.high_water != captured.ledger_high_water.get()
        || engine.high_water_sequence != captured.engine_high_water.get()
        || position.last_receipt != captured.ledger_receipt
        || engine.latest_receipt != captured.engine_receipt
        || clients != captured.clients
    {
        return Err(engine_mismatch());
    }
    Ok((ledger, receipts))
}

pub(super) fn verify_engine_position(
    ledger: &Ledger,
    position: &EnginePosition,
    engine: &ProducerStatus,
) -> Result<()> {
    if position
        .registration_commit
        .is_some_and(|commit| commit != engine.registration_commit)
    {
        return Err(engine_mismatch());
    }
    if engine.high_water_sequence == position.high_water {
        if engine.latest_request_sha256 != position.last_sha256
            || engine.latest_receipt != position.last_receipt
        {
            return Err(engine_mismatch());
        }
    } else {
        let entry = ledger.pending()?.ok_or_else(engine_mismatch)?;
        let receipt = engine.latest_receipt.as_ref().ok_or_else(engine_mismatch)?;
        if entry.state != DeliveryState::Assigned
            || entry.engine_sequence != Some(engine.high_water_sequence)
            || position.high_water.checked_add(1) != Some(engine.high_water_sequence)
            || engine.latest_request_sha256.as_deref() != Some(entry.submission.sha256.as_str())
            || position
                .last_receipt
                .as_ref()
                .is_some_and(|prior| prior.commit >= receipt.commit)
        {
            return Err(engine_mismatch());
        }
    }
    Ok(())
}

pub(super) fn engine_mismatch() -> Error {
    Error::new(
        "GATEWAY_ENGINE_MISMATCH",
        "gateway assignment does not match the engine producer history",
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterInput {
    operation_id: Id,
    label: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetireClientInput {
    generation: DecimalU64,
    operation_id: Id,
    last_sequence: DecimalU64,
    last_request_sha256: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivateClientInput {
    generation: DecimalU64,
    operation_id: Id,
    label: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IdentityInput {
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    sha256: String,
}

impl IdentityInput {
    fn into_submission(self, slot: u32) -> Submission {
        Submission {
            client: ClientKey {
                slot,
                generation: self.generation.get(),
            },
            sequence: self.sequence.get(),
            id: self.submission_id,
            sha256: self.sha256,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmissionInput {
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    sha256: String,
    expected_commit: Option<DecimalU64>,
    mutations: Vec<Mutation>,
    #[serde(default)]
    schema_versions: std::collections::BTreeMap<Id, DecimalU64>,
}

impl SubmissionInput {
    fn into_parts(self, slot: u32) -> (Submission, Request) {
        let identity = IdentityInput {
            generation: self.generation,
            sequence: self.sequence,
            submission_id: self.submission_id,
            sha256: self.sha256,
        }
        .into_submission(slot);
        let request = Request {
            schema_versions: self.schema_versions,
            expected_commit: self.expected_commit,
            operations: self.mutations,
        };
        (identity, request)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReapplicationInput {
    review: u32,
    submission: SubmissionInput,
}

fn client_document(client: Client, latest: Option<Delivery>) -> Value {
    json!({"slot":client.key.slot.to_string(),"generation":client.key.generation.to_string(),
        "label":client.label,"high_water":client.high_water.to_string(),
        "latest":latest.map(delivery_document)})
}

fn delivery_document(delivery: Delivery) -> Value {
    let state = match delivery.state {
        DeliveryState::Accepted => "accepted",
        DeliveryState::Assigned => "assigned",
        DeliveryState::Acknowledged => "acknowledged",
        DeliveryState::Fenced => "not_accepted_fenced",
        DeliveryState::Terminal if matches!(delivery.receipt, Some(Receipt::Committed(_))) => {
            "engine_committed"
        }
        DeliveryState::Terminal => "engine_rejected",
    };
    let mut result = submission_document(&delivery.submission);
    result["state"] = json!(state);
    result["engine_sequence"] = json!(delivery.engine_sequence.map(DecimalU64::new));
    result["receipt"] = json!(delivery.receipt);
    result
}

fn submission_document(key: &Submission) -> Value {
    json!({"slot":key.client.slot.to_string(),"generation":key.client.generation.to_string(),
        "sequence":key.sequence.to_string(),"submission_id":key.id,"sha256":key.sha256})
}

#[cfg(test)]
#[path = "crash_tests.rs"]
mod crash_tests;
