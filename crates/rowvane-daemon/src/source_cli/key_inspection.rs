use super::{Client, Workspace, decode, input_bytes, open_private_directory, read_session};
use crate::{api::ReadCut, client_submit::same_live_session};
use rowvane_core::{
    DataType, Error, Result, Value,
    durable::{DecimalU64, Id, SourceKeyInspection, SourceKeyState},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Deserialize, Serialize)]
pub(crate) struct SourceKeyReport {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    #[serde(flatten)]
    observation: SourceKeyInspection,
}

fn invalid_input() -> Error {
    Error::new(
        "SOURCE_KEY_INPUT",
        "provide a regular JSON file with an exact non-null INT64 or TEXT key",
    )
}

pub(crate) async fn inspect_source_key(
    runtime_path: &Path,
    source: Id,
    input: &Path,
) -> Result<SourceKeyReport> {
    let bytes = input_bytes(input, 128 * 1024).map_err(|_| invalid_input())?;
    let key: Value = decode(&bytes).map_err(|_| invalid_input())?;
    let key_type = key.data_type();
    if key.is_null() || !matches!(key_type, DataType::Int64 | DataType::Text) {
        return Err(invalid_input());
    }
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Workspace = client.checked_get("/api/v1/status").await?;
    if !status.supports("source_key_inspection") {
        return Err(Error::new(
            "SOURCE_KEY_UNSUPPORTED",
            "the workspace does not provide source key inspection",
        ));
    }
    let expected = ReadCut {
        instance_id: status.instance_id,
        run_id: client.run_id.clone(),
        published_commit: status.published_commit,
    };
    #[derive(Serialize)]
    struct Request {
        expected: ReadCut,
        key: Value,
    }
    let request = Request { expected, key };
    let report: SourceKeyReport = client
        .checked_post(
            &format!("/api/v1/sources/{}/keys/inspect", source.as_str()),
            &request,
        )
        .await?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "SOURCE_KEY_CUT_CHANGED",
            "the session changed during source key inspection",
        ));
    }
    report.check(&request.expected, &source, key_type)?;
    Ok(report)
}

impl SourceKeyReport {
    fn check(&self, expected: &ReadCut, source: &Id, key_type: DataType) -> Result<()> {
        let marker = &self.observation;
        let valid_revision = if marker.state == SourceKeyState::Unseen {
            marker.revision.is_none() && marker.revision_schema_version.is_none()
        } else {
            marker.revision.is_some()
                && marker
                    .revision_schema_version
                    .is_some_and(|version| version.get() > 0 && version <= marker.schema_version)
        };
        let valid_retirement = match &marker.retirement {
            Some(retirement) => {
                marker.state == SourceKeyState::Retired
                    && retirement.partition < 32
                    && retirement.commit.get() > 0
                    && retirement.commit <= self.published_commit
                    && retirement.control_sequence.get() > 0
            }
            None => marker.state != SourceKeyState::Retired,
        };
        if self.instance_id != expected.instance_id
            || self.run_id != expected.run_id
            || self.published_commit != expected.published_commit
            || &marker.source_id != source
            || marker.key_type != key_type
            || marker.epoch.get() == 0
            || marker.schema_version.get() == 0
            || !valid_revision
            || !valid_retirement
        {
            return Err(Error::new(
                "SOURCE_KEY_MISMATCH",
                "the daemon returned inconsistent source key metadata",
            ));
        }
        Ok(())
    }
}
