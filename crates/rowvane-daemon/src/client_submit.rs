mod files;
mod http;
mod inspection;
mod managed;
mod preparation;

use crate::{
    api::{ReadCut, decode},
    session::random_id,
    transport::BODY_LIMIT,
};
use files::ClientFiles;
pub(crate) use files::{
    check_runtime_path, input_bytes, open_private_directory, read_session, read_session_if_present,
    same_live_session,
};
pub(crate) use http::{Client, is_digest};
pub(crate) use inspection::{check_transaction, inspect_client, prepare_write_proof};
use managed::ManagedClient;
pub(crate) use managed::{list_producer_slots, parse_slot};
pub(crate) use preparation::prepare_transaction;
use rowvane_core::{
    Error, Result,
    database::Mutation,
    durable::{DecimalU64, Id, ProducerSlotKey, Request, StableReceipt, request_sha256},
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

#[derive(Deserialize)]
struct Cut {
    instance_id: Id,
    published_commit: DecimalU64,
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    cut: Cut,
    api_major: u16,
    lifecycle: String,
    capabilities: Vec<String>,
    authority_epoch: Option<Id>,
    write_lineage: Option<crate::catalog_apply::SourceLineage>,
}

#[derive(Deserialize)]
struct ProducerStatus {
    #[serde(flatten)]
    cut: Cut,
    producer_id: Option<Id>,
    key: Option<ProducerSlotKey>,
    high_water_sequence: DecimalU64,
    #[serde(deserialize_with = "required_option")]
    latest_request_sha256: Option<String>,
    #[serde(deserialize_with = "required_option")]
    latest_receipt: Option<StableReceipt>,
}

#[derive(Deserialize)]
struct RegistrationReply {
    #[serde(flatten)]
    cut: Cut,
    producer_id: Id,
    commit_id: DecimalU64,
    outcome: String,
}

#[derive(Deserialize)]
struct CommitReply {
    #[serde(flatten)]
    cut: Cut,
    producer_id: Option<Id>,
    key: Option<ProducerSlotKey>,
    sequence: DecimalU64,
    commit_id: DecimalU64,
    outcome: String,
    receipt: StableReceipt,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_commit: Option<DecimalU64>,
    mutations: Vec<Mutation>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    schema_versions: BTreeMap<Id, DecimalU64>,
}

impl From<Batch> for Request {
    fn from(batch: Batch) -> Self {
        Self {
            expected_commit: batch.expected_commit,
            operations: batch.mutations,
            schema_versions: batch.schema_versions,
        }
    }
}

fn transaction_wire(
    request: &Request,
    sequence: DecimalU64,
    producer_id: &Id,
    key: Option<ProducerSlotKey>,
) -> Value {
    let mut wire = json!({
        "sequence":sequence,
        "expected_commit":request.expected_commit,
        "mutations":request.operations,
    });
    if let Some(key) = key {
        wire["key"] = json!(key);
    } else {
        wire["producer_id"] = json!(producer_id);
    }
    if !request.schema_versions.is_empty() {
        wire["schema_versions"] = json!(request.schema_versions);
    }
    wire
}

fn transaction_check_wire(expected: &ReadCut, request: Value) -> Value {
    json!({"expected":expected,"request":request})
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    sequence: DecimalU64,
    sha256: String,
    request: Request,
    attempted_run: Id,
}

impl Pending {
    fn wire(&self, state: &State) -> Value {
        transaction_wire(
            &self.request,
            self.sequence,
            &state.producer_id,
            state.key(),
        )
    }

    fn validate_receipt(&self, minimum_commit: DecimalU64, receipt: &StableReceipt) -> Result<()> {
        if receipt.commit <= minimum_commit
            || receipt.operation_count.get() != self.request.operations.len() as u64
            || receipt.changed_key_count > receipt.operation_count
            || self
                .request
                .expected_commit
                .is_some_and(|cut| cut.get().checked_add(1) != Some(receipt.commit.get()))
        {
            return Err(reconcile());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirmed {
    sequence: DecimalU64,
    sha256: String,
    receipt: StableReceipt,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    version: u8,
    instance_id: Id,
    #[serde(deserialize_with = "required_option")]
    authority_epoch: Option<Id>,
    producer_id: Id,
    published_commit: DecimalU64,
    registered: bool,
    #[serde(deserialize_with = "required_option")]
    confirmed: Option<Confirmed>,
    #[serde(deserialize_with = "required_option")]
    pending: Option<Pending>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    managed: Option<ManagedClient>,
}

impl State {
    fn key(&self) -> Option<ProducerSlotKey> {
        self.managed.as_ref().map(|managed| managed.key)
    }

    fn matches_producer(&self, producer_id: Option<&Id>, key: Option<ProducerSlotKey>) -> bool {
        match self.key() {
            Some(expected) => {
                key == Some(expected) && producer_id.is_none_or(|id| id == &self.producer_id)
            }
            None => key.is_none() && producer_id == Some(&self.producer_id),
        }
    }

    fn high_water(&self) -> DecimalU64 {
        self.confirmed
            .as_ref()
            .map_or(DecimalU64::new(0), |record| record.sequence)
    }

    fn next(&self) -> Result<DecimalU64> {
        self.high_water()
            .get()
            .checked_add(1)
            .map(DecimalU64::new)
            .ok_or_else(|| Error::new("SEQUENCE_EXHAUSTED", "the client sequence is exhausted"))
    }

    fn verify(&self, status: &Status) -> Result<()> {
        self.verify_cut(&status.cut)?;
        let versioned = match (self.version, &self.managed) {
            (1, None) => true,
            (2, Some(managed)) => managed.valid(self),
            _ => false,
        };
        if !versioned
            || self.authority_epoch != status.authority_epoch
            || (!self.registered && (self.confirmed.is_some() || self.pending.is_some()))
            || self.confirmed.as_ref().is_some_and(|record| {
                record.sequence.get() == 0
                    || record.receipt.commit.get() == 0
                    || record.receipt.commit > self.published_commit
                    || record.receipt.changed_key_count > record.receipt.operation_count
                    || !http::is_digest(&record.sha256)
            })
        {
            return Err(reconcile());
        }
        if let Some(pending) = &self.pending
            && (Some(pending.sequence) != self.next().ok()
                || request_sha256(&pending.request).ok().as_ref() != Some(&pending.sha256))
        {
            return Err(reconcile());
        }
        Ok(())
    }

    fn verify_cut(&self, cut: &Cut) -> Result<()> {
        if self.instance_id != cut.instance_id || self.published_commit > cut.published_commit {
            return Err(reconcile());
        }
        Ok(())
    }

    async fn producer(&self, client: &Client) -> Result<ProducerStatus> {
        self.find_producer(client).await?.ok_or_else(reconcile)
    }

    async fn find_producer(&self, client: &Client) -> Result<Option<ProducerStatus>> {
        let route = match self.key() {
            Some(key) => format!(
                "/api/v1/producer-slots/{}/{}/status",
                key.slot,
                key.generation.get()
            ),
            None => format!("/api/v1/producers/{}/status", self.producer_id.as_str()),
        };
        let status: ProducerStatus = match client.checked_get(&route).await {
            Ok(status) => status,
            Err(error) if error.code == "UNKNOWN_PRODUCER" => return Ok(None),
            Err(error) => return Err(error),
        };
        self.verify_cut(&status.cut)?;
        if status.producer_id.as_ref() != Some(&self.producer_id) || status.key != self.key() {
            return Err(reconcile());
        }
        Ok(Some(status))
    }

    fn matches_confirmed(&self, status: &ProducerStatus) -> bool {
        let confirmed = self.confirmed.as_ref();
        status.high_water_sequence == self.high_water()
            && status.latest_request_sha256.as_ref() == confirmed.map(|record| &record.sha256)
            && status.latest_receipt.as_ref() == confirmed.map(|record| &record.receipt)
    }

    fn pending_receipt<'a>(&self, status: &'a ProducerStatus) -> Result<&'a StableReceipt> {
        let pending = self.pending.as_ref().ok_or_else(reconcile)?;
        let receipt = status.latest_receipt.as_ref().ok_or_else(reconcile)?;
        if status.high_water_sequence != pending.sequence
            || status.latest_request_sha256.as_ref() != Some(&pending.sha256)
            || receipt.commit > status.cut.published_commit
        {
            return Err(reconcile());
        }
        pending.validate_receipt(self.published_commit, receipt)?;
        Ok(receipt)
    }

    fn confirm(&mut self, status: ProducerStatus) -> Result<()> {
        let receipt = self.pending_receipt(&status)?.clone();
        let pending = self.pending.as_ref().ok_or_else(reconcile)?;
        self.confirmed = Some(Confirmed {
            sequence: pending.sequence,
            sha256: pending.sha256.clone(),
            receipt,
        });
        self.pending = None;
        self.published_commit = status.cut.published_commit;
        Ok(())
    }

    fn result(&self) -> Result<Value> {
        let record = self.confirmed.as_ref().ok_or_else(no_receipt)?;
        let mut result = json!({
            "instance_id":self.instance_id,
            "producer_id":self.producer_id,
            "sequence":record.sequence,
            "request_sha256":record.sha256,
            "receipt":record.receipt,
        });
        if let Some(key) = self.key() {
            result["key"] = json!(key);
        }
        Ok(result)
    }
}

fn not_registered() -> Error {
    Error::new(
        "CLIENT_NOT_REGISTERED",
        "run register-client to initialize this client",
    )
}

pub(crate) enum Action<'a> {
    Register(Option<ProducerSlotKey>),
    Submit(Option<&'a Path>),
    Retire,
}

pub(crate) async fn run(runtime: &Path, directory: &Path, action: Action<'_>) -> Result<Value> {
    let (files, session) = ClientFiles::open(directory, runtime)?;
    let mut client = Client::new(session)?;
    let status: Status = client.get("/api/v1/status").await?;
    if status.api_major != 1
        || !status
            .capabilities
            .iter()
            .any(|value| value == "durable_receipts")
    {
        return Err(http::protocol());
    }
    if status.lifecycle != "ready" {
        return Err(Error::new(
            "NOT_READY",
            "the engine is not ready to admit writes",
        ));
    }
    client.write_epoch.clone_from(&status.authority_epoch);
    let existing = files.load()?;
    if let Some(state) = &existing {
        state.verify(&status)?;
    }
    match action {
        Action::Register(Some(key)) => {
            return managed::register(&client, &status, &files, existing, key).await;
        }
        Action::Retire => return managed::retire(&client, &status, &files, existing).await,
        _ => {}
    }
    let register = matches!(action, Action::Register(None));
    let request = match action {
        Action::Register(None) => None,
        Action::Submit(path) => path,
        _ => unreachable!("managed lifecycle has its own path"),
    };
    let mut state = if let Some(state) = existing {
        state
    } else {
        if !register && request.is_none() {
            return Err(no_receipt());
        }
        let state = State {
            version: 1,
            instance_id: status.cut.instance_id.clone(),
            authority_epoch: status.authority_epoch.clone(),
            producer_id: Id::new(&random_id().map_err(|_| files::storage())?)?,
            published_commit: status.cut.published_commit,
            registered: false,
            confirmed: None,
            pending: None,
            managed: None,
        };
        files.save(&state)?;
        state
    };
    if let Some(managed) = &state.managed {
        managed.require_active()?;
        managed::require_identity(&status)?;
        if register {
            return Err(Error::new(
                "CLIENT_SLOT_SELECTION",
                "provide this managed client's slot and generation",
            ));
        }
    }
    if (register || request.is_some()) && state.pending.is_some() {
        return Err(Error::new(
            "PENDING_REQUEST",
            "run submit without --request to resolve the retained request",
        ));
    }
    let next = request
        .map(|path| prepare(&state, path, &client.run_id))
        .transpose()?;
    if !state.registered {
        if next
            .as_ref()
            .is_some_and(|pending| pending.request.expected_commit.is_some())
        {
            return Err(Error::new(
                "CLIENT_NOT_REGISTERED",
                "run register-client before choosing an expected commit for this client",
            ));
        }
        if !register && next.is_none() {
            return Err(no_receipt());
        }
        let registered: RegistrationReply = client
            .post(
                "/api/v1/producers",
                &json!({
                    "producer_id":state.producer_id,
                    "definition":{"label":"RowVane CLI"},
                }),
            )
            .await?;
        state.verify_cut(&registered.cut)?;
        if registered.producer_id != state.producer_id
            || registered.outcome != "committed"
            || registered.commit_id.get() == 0
            || registered.commit_id > registered.cut.published_commit
        {
            return Err(reconcile());
        }
        let producer = state.producer(&client).await?;
        if !state.matches_confirmed(&producer)
            || producer.cut.published_commit < registered.cut.published_commit
        {
            return Err(reconcile());
        }
        state.registered = true;
        state.published_commit = producer.cut.published_commit;
        files.save(&state)?;
    }

    let producer = state.producer(&client).await?;
    if !state.matches_confirmed(&producer) {
        state.confirm(producer)?;
        files.save(&state)?;
        return state.result();
    }
    if register {
        if producer.cut.published_commit > state.published_commit {
            state.published_commit = producer.cut.published_commit;
            files.save(&state)?;
        }
        return Ok(json!({
            "instance_id":state.instance_id,
            "producer_id":state.producer_id,
            "published_commit":state.published_commit,
        }));
    }
    let mut sole_attempt = next.is_some();
    if let Some(pending) = next {
        state.published_commit = producer.cut.published_commit;
        state.pending = Some(pending);
        files.save(&state)?;
    } else if let Some(pending) = &mut state.pending
        && pending.attempted_run != client.run_id
    {
        // The old daemon cannot admit a delayed request after a new run has recovered.
        sole_attempt = true;
        pending.attempted_run = client.run_id.clone();
        files.save(&state)?;
    }
    if let Some(pending) = &state.pending {
        let route = if state.key().is_some() {
            "/api/v1/producer-slots/transactions"
        } else {
            "/api/v1/transactions"
        };
        let written: CommitReply = match client.post(route, &pending.wire(&state)).await {
            Ok(written) => written,
            Err(error) => {
                if sole_attempt && definitive_rejection(&error.code) {
                    let producer = state.producer(&client).await?;
                    if !state.matches_confirmed(&producer) {
                        return Err(reconcile());
                    }
                    state.pending = None;
                    state.published_commit = producer.cut.published_commit;
                    files.save(&state)?;
                }
                return Err(error);
            }
        };
        state.verify_cut(&written.cut)?;
        if !state.matches_producer(written.producer_id.as_ref(), written.key)
            || written.sequence != pending.sequence
            || written.outcome != "committed"
            || written.commit_id != written.receipt.commit
            || written.commit_id > written.cut.published_commit
        {
            return Err(reconcile());
        }
        pending.validate_receipt(state.published_commit, &written.receipt)?;
        let producer = state.producer(&client).await?;
        if producer.latest_receipt.as_ref() != Some(&written.receipt)
            || producer.cut.published_commit < written.cut.published_commit
        {
            return Err(reconcile());
        }
        state.confirm(producer)?;
        files.save(&state)?;
    } else if producer.cut.published_commit > state.published_commit {
        state.published_commit = producer.cut.published_commit;
        files.save(&state)?;
    }
    state.result()
}

fn prepare(state: &State, path: &Path, run_id: &Id) -> Result<Pending> {
    let request = read_batch(path)?;
    let pending = Pending {
        sequence: state.next()?,
        sha256: request_sha256(&request)?,
        request,
        attempted_run: run_id.clone(),
    };
    if pending.wire(state).to_string().len() > BODY_LIMIT {
        return Err(Error::new(
            "BODY_LIMIT",
            "the prepared transaction exceeds the request limit",
        ));
    }
    Ok(pending)
}

pub(crate) fn fingerprint_request(path: &Path) -> Result<Value> {
    let request = read_batch(path)?;
    Ok(json!({
        "format_version":"1",
        "request_sha256":crate::gateway::submission_fingerprint(&request)?,
        "operation_count":request.operations.len(),
    }))
}

fn read_batch(path: &Path) -> Result<Request> {
    let batch: Batch = decode(&input_bytes(path, BODY_LIMIT)?)?;
    Ok(batch.into())
}

fn required_option<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

fn definitive_rejection(code: &str) -> bool {
    matches!(
        code,
        "CONFLICT"
            | "DUPLICATE_KEY"
            | "TYPE_MISMATCH"
            | "UNKNOWN_TABLE"
            | "INVALID_BODY"
            | "SCHEMA_VERSION_STALE"
            | "NULL_NOT_ALLOWED"
    )
}

fn reconcile() -> Error {
    Error::new(
        "CLIENT_RECONCILE",
        "client history differs from the running engine; inspect before resuming",
    )
}

fn no_receipt() -> Error {
    Error::new(
        "NO_RECEIPT",
        "this client has no pending request or confirmed receipt",
    )
}
