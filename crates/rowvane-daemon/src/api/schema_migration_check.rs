use super::{
    EngineAccess, Envelope, PublishedRead, ReadCut, Reply, StoreLifecycle,
    catalog_dependencies::{View, dependent_views, valid_views},
    decode, encode_reply_bounded, published_reply, view_building,
};
use crate::{
    client_submit::{Client, input_bytes, open_private_directory, read_session, same_live_session},
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Result,
    durable::{AddColumnRequest, DecimalU64, Id, SchemaMigrationCheck},
};
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Arc};

pub(crate) const ROUTE: &str = "/api/v1/catalog/migrations/check";
pub(crate) const CAPABILITY: &str = "schema_migration_check";
const MAX_WORK: u64 = 250_000;
const MAX_STAGED_BYTES: u64 = 16 * 1_048_576;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CheckRequest {
    expected: ReadCut,
    request: AddColumnRequest,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CheckState {
    WouldCommit,
    AlreadyCommitted,
}

#[derive(Deserialize, Serialize)]
struct Observation {
    operation_id: Id,
    table_id: Id,
    state: CheckState,
    proposed_schema_version: DecimalU64,
    row_count: DecimalU64,
    views: Vec<View>,
    receipt_commit: Option<DecimalU64>,
    work_units: Option<DecimalU64>,
    staged_bytes_estimate: Option<DecimalU64>,
}

impl Observation {
    fn from_check(check: SchemaMigrationCheck, views: Vec<View>) -> Self {
        Self {
            operation_id: check.receipt.operation_id,
            table_id: check.receipt.table_id,
            state: if check.already_committed {
                CheckState::AlreadyCommitted
            } else {
                CheckState::WouldCommit
            },
            proposed_schema_version: check.receipt.schema_version,
            row_count: check.row_count,
            views,
            receipt_commit: check.already_committed.then_some(check.receipt.commit),
            work_units: check.work_units,
            staged_bytes_estimate: check.staged_bytes_estimate,
        }
    }
}

fn shifted() -> Error {
    Error::new(
        "SCHEMA_MIGRATION_CHECK_CUT_CHANGED",
        "the column addition check moved to a different workspace cut",
    )
}

fn require_cut(expected: &ReadCut, root: &PublishedRead, run: &str) -> Result<()> {
    if !expected.matches(root, run) {
        return Err(shifted());
    }
    match root.lifecycle {
        StoreLifecycle::Ready => Ok(()),
        StoreLifecycle::Faulted => Err(Error::new("WRITER_FAULTED", "engine requires recovery")),
        StoreLifecycle::ReconciliationRequired => Err(Error::new(
            "RESTORE_RECONCILIATION_REQUIRED",
            "the restored engine requires reconciliation before writes",
        )),
    }
}

impl EngineAccess {
    pub(super) fn check_schema_migration(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self.read_evaluation.try_lock().map_err(|_| {
            Error::new(
                "SCHEMA_MIGRATION_CHECK_BUSY",
                "another bounded evaluation is running",
            )
        })?;
        let CheckRequest { expected, request } = decode(&command.body)?;
        let state = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_cut(&expected, root, events.run_id())?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(view_building());
            }
            Arc::clone(&root.state)
        };
        let checked = state
            .check_schema_migration(request, MAX_WORK, MAX_STAGED_BYTES)
            .map_err(|error| match error.code.as_str() {
                "WORK_LIMIT" | "MEMORY_LIMIT" | "GROUP_LIMIT" | "DELTA_LIMIT" => Error::new(
                    "SCHEMA_MIGRATION_CHECK_LIMIT",
                    "the column addition exceeded the read-only check budget",
                ),
                _ => error,
            })
            .and_then(|check| {
                let views = dependent_views(&state, &check.receipt.table_id)?;
                Ok(Observation::from_check(check, views))
            });
        drop(state);
        {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_cut(&expected, root, events.run_id())?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(view_building());
            }
        }
        Ok(encode_reply_bounded(
            published_reply(
                &expected.instance_id,
                expected.published_commit.get(),
                expected.run_id.as_str(),
                command.id,
                checked?,
            ),
            BODY_LIMIT,
        ))
    }
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    cut: ReadCut,
    api_major: u16,
    capabilities: Vec<String>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Report {
    #[serde(flatten)]
    cut: ReadCut,
    #[serde(skip_serializing)]
    request_id: DecimalU64,
    #[serde(flatten)]
    observation: Observation,
}

impl Report {
    fn valid(&self, expected: &CheckRequest) -> bool {
        let observation = &self.observation;
        self.cut == expected.expected
            && self.request_id.get() > 0
            && observation.operation_id == expected.request.operation_id
            && observation.table_id == expected.request.table_id
            && expected
                .request
                .expected_schema_version
                .get()
                .checked_add(1)
                == Some(observation.proposed_schema_version.get())
            && valid_views(&observation.views, self.cut.published_commit)
            && match observation.state {
                CheckState::WouldCommit => {
                    observation.receipt_commit.is_none()
                        && observation
                            .work_units
                            .is_some_and(|work| (1..=MAX_WORK).contains(&work.get()))
                        && observation
                            .staged_bytes_estimate
                            .is_some_and(|bytes| (1..=MAX_STAGED_BYTES).contains(&bytes.get()))
                }
                CheckState::AlreadyCommitted => {
                    observation.work_units.is_none()
                        && observation.staged_bytes_estimate.is_none()
                        && observation.receipt_commit.is_some_and(|commit| {
                            commit.get() > 0 && commit <= self.cut.published_commit
                        })
                }
            }
    }
}

pub(crate) async fn check(runtime_path: &Path, request_path: &Path) -> Result<Report> {
    let request = decode(&input_bytes(request_path, BODY_LIMIT)?)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 || !status.capabilities.iter().any(|name| name == CAPABILITY) {
        return Err(Error::new(
            "SCHEMA_MIGRATION_CHECK_UNSUPPORTED",
            "the running daemon does not provide a column addition check",
        ));
    }
    let input = CheckRequest {
        expected: status.cut,
        request,
    };
    let report: Report = client
        .checked_post_bounded(ROUTE, &input, BODY_LIMIT)
        .await?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(shifted());
    }
    if !report.valid(&input) {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "invalid checked column addition response",
        ));
    }
    Ok(report)
}
