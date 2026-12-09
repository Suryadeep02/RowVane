use super::{PublishedRead, ReadCut, Reply, decode};
use crate::client_submit::Client;
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceEnrollment, SourceEnrollmentState},
};
use serde::{Deserialize, Serialize};

pub(crate) const CAPABILITY: &str = "source_enrollment_check";
pub(crate) const ROUTE: &str = "/api/v1/sources/check-registration";
pub(crate) const MAX_INPUT_BYTES: usize = 16 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    expected: ReadCut,
    entries: Vec<SourceEnrollment>,
}

#[derive(Deserialize, Serialize)]
struct Observation {
    source_id: Id,
    state: SourceEnrollmentState,
}

#[derive(Deserialize)]
struct Report {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    entries: Vec<Observation>,
}

pub(super) fn read(root: &PublishedRead, run: &str, id: u64, body: &[u8]) -> Result<Reply> {
    let Request { expected, entries } = decode(body)?;
    if !expected.matches(root, run) {
        return Err(Error::new(
            "SOURCE_ENROLLMENT_CUT_CHANGED",
            "source enrollment check moved to a different cut",
        ));
    }
    let decision = root.state.check_source_enrollment(&entries)?;
    let entries: Vec<_> = entries
        .into_iter()
        .zip(decision)
        .map(|(entry, state)| Observation {
            source_id: entry.source_id,
            state,
        })
        .collect();
    Ok(root.reply(run, id, serde_json::json!({"entries":entries})))
}

pub(crate) async fn check(
    client: &Client,
    instance_id: &Id,
    published_commit: DecimalU64,
    entries: Vec<SourceEnrollment>,
) -> Result<Vec<SourceEnrollmentState>> {
    let request = Request {
        expected: ReadCut {
            instance_id: instance_id.clone(),
            run_id: client.run_id.clone(),
            published_commit,
        },
        entries,
    };
    let observed: Report = client.checked_post(ROUTE, &request).await?;
    if observed.instance_id != *instance_id
        || observed.run_id != client.run_id
        || observed.published_commit != published_commit
        || observed.entries.len() != request.entries.len()
        || observed
            .entries
            .iter()
            .zip(&request.entries)
            .any(|(reply, wanted)| reply.source_id != wanted.source_id)
    {
        return Err(Error::new(
            "SOURCE_ENROLLMENT_CUT_CHANGED",
            "the response does not match the requested enrollment and cut",
        ));
    }
    Ok(observed
        .entries
        .into_iter()
        .map(|entry| entry.state)
        .collect())
}
