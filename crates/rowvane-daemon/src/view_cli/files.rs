use super::{Selector, Status, View, ViewInventory, incompatible};
use crate::{
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    snapshot_export::ResultFile,
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{DecimalU64, Id},
    sql::MAX_SQL_BYTES,
};
use serde::{Deserialize, Serialize};
use std::{io::Write, path::Path};

#[derive(Deserialize)]
struct SavedView {
    #[serde(flatten)]
    metadata: View,
    sql: String,
}

#[derive(Serialize)]
pub(crate) struct SavedSqlReceipt {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    view_id: Id,
    name: Identifier,
    generation: DecimalU64,
    bytes: DecimalU64,
}

pub(crate) async fn export_saved_sql(
    runtime_path: &Path,
    selector: Selector,
    output: &Path,
    consent: bool,
) -> Result<SavedSqlReceipt> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 || status.run_id.as_ref() != Some(&client.run_id) {
        return Err(incompatible());
    }
    if !consent
        && status
            .capabilities
            .iter()
            .any(|name| name == "encrypted_storage")
    {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "this writes unencrypted saved SQL; use --confirm-plaintext yes to proceed",
        ));
    }
    let catalog: ViewInventory<SavedView> = client.checked_catalog().await?;
    catalog.check(&status.instance_id, status.published_commit, |view| {
        &view.metadata
    })?;
    if catalog.run_id != client.run_id || !same_live_session(runtime_path, &runtime, &client)? {
        return Err(incompatible());
    }
    let selected = selector.select(catalog.views.iter(), |view| &view.metadata)?;
    let bytes = selected.sql.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_SQL_BYTES {
        return Err(incompatible());
    }
    publish(output, bytes)?;
    Ok(SavedSqlReceipt {
        instance_id: catalog.instance_id,
        run_id: catalog.run_id,
        published_commit: catalog.published_commit,
        view_id: selected.metadata.view_id.clone(),
        name: selected.metadata.name.clone(),
        generation: selected.metadata.generation,
        bytes: DecimalU64::new(bytes.len() as u64),
    })
}

pub(super) fn publish(output: &Path, bytes: &[u8]) -> Result<()> {
    let destination = |_| {
        Error::new(
            "VIEW_FILE_DESTINATION",
            "could not publish the view file at a new owner-only path",
        )
    };
    let file = ResultFile::new(output).map_err(destination)?;
    let mut data = file.data_file().map_err(destination)?;
    data.write_all(bytes).map_err(destination)?;
    data.sync_all().map_err(destination)?;
    file.publish(&data).map_err(destination)
}
