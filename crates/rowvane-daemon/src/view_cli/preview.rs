use super::{Client, open_private_directory, read_query_sql, read_session};
use crate::{
    api::{ReadCut, query_preview::MAX_QUERY_PREVIEW_ROWS},
    bag_prefix::{self, PreviewRow},
    client_submit::check_runtime_path,
};
use rowvane_core::{
    Column, Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    capabilities: Vec<String>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Preview {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    columns: Vec<Column>,
    total_rows: DecimalU64,
    total_multiplicity: String,
    rows: Vec<PreviewRow>,
    truncated: bool,
}

pub(crate) async fn preview(
    runtime_path: &Path,
    sql_path: &Path,
    consent: bool,
) -> Result<Preview> {
    let sql = read_query_sql(sql_path)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1
        || !status
            .capabilities
            .iter()
            .any(|name| name == "query_preview")
    {
        return Err(Error::new(
            "QUERY_PREVIEW_UNSUPPORTED",
            "the workspace does not provide unsaved-query previews",
        ));
    }
    if !consent
        && status
            .capabilities
            .iter()
            .any(|name| name == "encrypted_storage")
    {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "the preview prints unencrypted rows; use --confirm-plaintext yes to proceed",
        ));
    }
    let expected = ReadCut {
        instance_id: status.instance_id,
        run_id: client.run_id.clone(),
        published_commit: status.published_commit,
    };
    let result: Preview = client.preview_query(&sql, &expected).await?;
    if !client.same_session(&Client::new(read_session(&runtime)?)?) {
        return Err(Error::new(
            "QUERY_CUT_CHANGED",
            "the workspace session changed during preview",
        ));
    }
    check_runtime_path(runtime_path, &runtime)?;
    result.check(&expected)?;
    Ok(result)
}

impl Preview {
    fn check(&self, expected: &ReadCut) -> Result<()> {
        let invalid = || {
            Error::new(
                "QUERY_PREVIEW_MISMATCH",
                "the daemon returned inconsistent preview rows at this workspace cut",
            )
        };
        let distinct = self.total_rows.get();
        let length = self.rows.len() as u64;
        if self.instance_id != expected.instance_id
            || self.run_id != expected.run_id
            || self.published_commit != expected.published_commit
            || self.rows.len() > MAX_QUERY_PREVIEW_ROWS
            || self.truncated != (length < distinct)
            || (distinct != 0 && length == 0)
        {
            return Err(invalid());
        }
        let total = bag_prefix::count(&self.total_multiplicity).ok_or_else(invalid)?;
        bag_prefix::check(&self.columns, &self.rows, distinct, total).ok_or_else(invalid)
    }
}
