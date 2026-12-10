use super::{
    convert::destination,
    csv_snapshot::{SnapshotCsv, check_row_request},
    spool::ReportDirectory,
};
use crate::{
    api::{
        ReadCut,
        table_inspection::{Query, Request, Storage},
    },
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    ingest::{csv_snapshot_schema, initial_snapshot_manifest},
    live_workspace::{Status, StatusFence},
    table_cli::Report,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde_json::{Value, json};
use std::{
    ffi::OsStr,
    io::{BufWriter, Write},
    path::Path,
};

const MAX_ROWS: u64 = 10_000;
const MAX_PAGES: usize = 1_024;

pub(crate) async fn export_table_csv(
    runtime_path: &Path,
    table: &Id,
    name: &OsStr,
    consent: bool,
    fence: &StatusFence,
) -> Result<Value> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    fence.check(&status.instance_id, status.published_commit)?;
    let supports = |capability| status.capabilities.iter().any(|item| item == capability);
    if status.api_major != 1 || !supports("table_paging") {
        return Err(Error::new(
            "TABLE_EXPORT_UNSUPPORTED",
            "the workspace does not provide table paging",
        ));
    }
    if supports("disk_backed_base") {
        return Err(unsupported_storage());
    }
    if !consent && supports("encrypted_storage") {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "table CSV export writes unencrypted rows; use --confirm-plaintext yes to proceed",
        ));
    }
    let expected = ReadCut {
        instance_id: status.instance_id,
        run_id: client.run_id.clone(),
        published_commit: status.published_commit,
    };
    let check_session = || -> Result<()> {
        if !same_live_session(runtime_path, &runtime, &client)? {
            return Err(Error::new(
                "TABLE_CUT_CHANGED",
                "the workspace session changed during table export",
            ));
        }
        Ok(())
    };
    let mut query = Request {
        expected,
        query: Query::Page { after: None },
    };
    let mut page: Report = client.inspect_table(table, &query).await?;
    check_session()?;
    let total = page.total_rows;
    if total.get() > MAX_ROWS {
        return Err(limit("the table exceeds the 10,000-row CSV export limit"));
    }
    if page.storage == Storage::Disk {
        return Err(unsupported_storage());
    }
    let definition = page.definition.clone();
    let schema_version = page.schema_version;
    let schema = definition.schema()?;
    let descriptor = csv_snapshot_schema(&definition)?;
    initial_snapshot_manifest(table, table, &definition, "0".repeat(64), None)
        .map_err(|_| limit("the effective columns exceed the CSV import manifest limit"))?;

    let mut output = ReportDirectory::in_runtime(&runtime, name).map_err(destination)?;
    let mut rows = SnapshotCsv::new(BufWriter::new(
        output.file("rows.csv").map_err(destination)?,
    ));
    rows.header(schema.columns())?;
    let mut seen = 0;
    for page_number in 1..=MAX_PAGES {
        if page.definition != definition
            || page.schema_version != schema_version
            || page.total_rows != total
            || page.storage != Storage::Memory
        {
            return Err(inconsistent_page());
        }
        let next = page.next_key(table, &query)?;
        seen += page.rows.len() as u64;
        if seen > total.get() || next.is_none() != (seen == total.get()) {
            return Err(inconsistent_page());
        }
        for row in &page.rows {
            check_row_request(row, table, total, Some(DecimalU64::new(u64::MAX)))?;
            rows.row(row)?;
        }
        let Some(after) = next else {
            break;
        };
        if page_number == MAX_PAGES {
            return Err(limit("the table exceeds the CSV export page limit"));
        }
        query.query = Query::Page { after: Some(after) };
        page = client.inspect_table(table, &query).await?;
        check_session()?;
    }

    let (mut writer, bytes, digest) = rows.finish();
    writer.flush().map_err(destination)?;
    let mut schema_file = output.file("schema.json").map_err(destination)?;
    serde_json::to_writer(&mut schema_file, &descriptor)
        .map_err(|e| destination(std::io::Error::other(e)))?;
    schema_file.write_all(b"\n").map_err(destination)?;
    output.sync_members().map_err(destination)?;
    check_session()?;
    output.publish_synced().map_err(destination)?;
    Ok(json!({
        "format":"csv_snapshot", "instance_id":query.expected.instance_id, "run_id":query.expected.run_id,
        "published_commit":query.expected.published_commit, "table_id":table, "schema_version":schema_version,
        "total_rows":total, "bytes":DecimalU64::new(bytes), "file_sha256":digest,
    }))
}

fn unsupported_storage() -> Error {
    Error::new(
        "TABLE_EXPORT_UNSUPPORTED_STORAGE",
        "CSV transfer requires a memory-backed table",
    )
}

fn inconsistent_page() -> Error {
    Error::new(
        "TABLE_INSPECTION_MISMATCH",
        "the daemon returned inconsistent table export pages",
    )
}

fn limit(message: &str) -> Error {
    Error::new("TABLE_EXPORT_LIMIT", message)
}
