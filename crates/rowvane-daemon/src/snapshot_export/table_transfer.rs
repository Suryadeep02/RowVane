use super::{
    convert::destination,
    csv_snapshot::{SnapshotCsv, check_row_request},
    spool::ReportDirectory,
    table_wire::{
        CAPABILITY, FORMAT, Header, LINE_LIMIT, ROW_LIMIT, Record, WIRE_LIMIT, incomplete,
    },
};
use crate::{
    api::{
        ReadCut, decode,
        table_inspection::{Query, Request, Storage},
    },
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    gateway::GatewayDirectory,
    ingest::{csv_snapshot_schema, initial_snapshot_manifest},
    live_workspace::{Status, StatusFence},
    table_cli::Report,
};
use http_body_util::BodyExt;
use rowvane_core::{
    Error, Result, Schema, Value as Cell,
    durable::{DecimalU64, Id, TableDefinition},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr,
    fs::File,
    io::{BufWriter, Write},
    path::Path,
    time::Duration,
};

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
    if supports(CAPABILITY) {
        let streamed = tokio::time::timeout(
            crate::transport::REQUEST_TIME + Duration::from_secs(5),
            pull_pinned(&client, table, &expected, &runtime, name, consent),
        )
        .await
        .map_err(|_| incomplete())?;
        match streamed {
            Ok((header, csv)) => return csv.publish(header, check_session),
            Err(error) if matches!(error.code.as_str(), "TABLE_PIN_LIMIT" | "TABLE_WIRE_LIMIT") => {
            }
            Err(error) => return Err(error),
        }
    }
    let (header, csv) =
        pull_pages(&client, table, expected, &runtime, name, &check_session).await?;
    csv.publish(header, check_session)
}

async fn pull_pages(
    client: &Client,
    table: &Id,
    expected: ReadCut,
    runtime: &GatewayDirectory,
    name: &OsStr,
    check_session: impl Fn() -> Result<()>,
) -> Result<(Header, TableCsv)> {
    let mut query = Request {
        expected,
        query: Query::Page { after: None },
    };
    let mut page: Report = client.inspect_table(table, &query).await?;
    check_session()?;
    let total = page.total_rows;
    if total.get() > ROW_LIMIT {
        return Err(limit("the table exceeds the 10,000-row CSV export limit"));
    }
    if page.storage == Storage::Disk {
        return Err(unsupported_storage());
    }
    let definition = page.definition.clone();
    let schema_version = page.schema_version;
    let mut csv = TableCsv::new(runtime, name, table, &definition)?;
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
            csv.rows.row(row)?;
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

    Ok((
        Header {
            cut: query.expected,
            table_id: table.clone(),
            definition,
            schema_version,
            total_rows: total,
        },
        csv,
    ))
}

struct TableCsv {
    rows: SnapshotCsv<BufWriter<File>>,
    output: ReportDirectory,
    descriptor: Value,
    schema: Schema,
}

impl TableCsv {
    fn new(
        runtime: &GatewayDirectory,
        name: &OsStr,
        table: &Id,
        definition: &TableDefinition,
    ) -> Result<Self> {
        let schema = definition.schema()?;
        let descriptor = csv_snapshot_schema(definition)?;
        initial_snapshot_manifest(table, table, definition, "0".repeat(64), None)
            .map_err(|_| limit("the effective columns exceed the CSV import manifest limit"))?;
        let mut output = ReportDirectory::in_runtime(runtime, name).map_err(destination)?;
        let mut rows = SnapshotCsv::new(BufWriter::new(
            output.file("rows.csv").map_err(destination)?,
        ));
        rows.header(schema.columns())?;
        Ok(Self {
            rows,
            output,
            descriptor,
            schema,
        })
    }

    fn publish(
        mut self,
        header: Header,
        check_session: impl FnOnce() -> Result<()>,
    ) -> Result<Value> {
        let (mut writer, bytes, digest) = self.rows.finish();
        writer.flush().map_err(destination)?;
        let mut schema_file = self.output.file("schema.json").map_err(destination)?;
        serde_json::to_writer(&mut schema_file, &self.descriptor)
            .map_err(|e| destination(std::io::Error::other(e)))?;
        schema_file.write_all(b"\n").map_err(destination)?;
        self.output.sync_members().map_err(destination)?;
        check_session()?;
        self.output.publish_synced().map_err(destination)?;
        Ok(json!({
            "format":"csv_snapshot", "instance_id":header.cut.instance_id, "run_id":header.cut.run_id,
            "published_commit":header.cut.published_commit, "table_id":header.table_id,
            "schema_version":header.schema_version, "total_rows":header.total_rows,
            "bytes":DecimalU64::new(bytes), "file_sha256":digest,
        }))
    }
}

struct PinnedCsv {
    header: Header,
    csv: TableCsv,
    previous: Option<Cell>,
    seen: u64,
}

impl PinnedCsv {
    fn row(&mut self, values: &[Cell]) -> Result<()> {
        if self.seen >= self.header.total_rows.get() {
            return Err(incomplete());
        }
        let schema = &self.csv.schema;
        schema.validate(values).map_err(|_| incomplete())?;
        let key = &values[schema.primary_key()];
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| previous >= key)
        {
            return Err(incomplete());
        }
        check_row_request(
            values,
            &self.header.table_id,
            self.header.total_rows,
            Some(DecimalU64::new(u64::MAX)),
        )?;
        self.csv.rows.row(values)?;
        self.previous = Some(key.clone());
        self.seen += 1;
        Ok(())
    }
}

async fn pull_pinned(
    client: &Client,
    table: &Id,
    minimum: &ReadCut,
    runtime: &GatewayDirectory,
    name: &OsStr,
    consent: bool,
) -> Result<(Header, TableCsv)> {
    let path = format!("/api/v1/tables/{}/export-rows", table.as_str());
    let (mut body, _connection) = client.post_ndjson(&path, minimum, consent).await?;
    let mut output: Option<PinnedCsv> = None;
    let mut digest = Sha256::new();
    let mut bytes = 0;
    let mut line = Vec::new();
    let mut complete = false;
    while let Some(frame) = body.frame().await {
        let data = frame
            .map_err(|_| incomplete())?
            .into_data()
            .map_err(|_| incomplete())?;
        for part in data.split_inclusive(|&byte| byte == b'\n') {
            if complete || part.len() > LINE_LIMIT.saturating_sub(line.len()) {
                return Err(incomplete());
            }
            line.extend_from_slice(part);
            if !line.ends_with(b"\n") {
                continue;
            }
            match decode::<Record>(&line).map_err(|_| incomplete())? {
                Record::Header { format, header } if output.is_none() => {
                    if format != FORMAT
                        || &header.table_id != table
                        || header.cut.instance_id != minimum.instance_id
                        || header.cut.run_id != minimum.run_id
                        || header.cut.published_commit.get() < minimum.published_commit.get()
                        || header.schema_version.get() == 0
                        || header.total_rows.get() > ROW_LIMIT
                    {
                        return Err(incomplete());
                    }
                    let csv = TableCsv::new(runtime, name, table, &header.definition)?;
                    output = Some(PinnedCsv {
                        header,
                        csv,
                        previous: None,
                        seen: 0,
                    });
                }
                Record::Row { values } => output.as_mut().ok_or_else(incomplete)?.row(&values)?,
                Record::Complete {
                    bytes: declared,
                    sha256,
                    total_rows,
                } => {
                    let output = output.as_ref().ok_or_else(incomplete)?;
                    if line.len() > 1_024
                        || declared.get() != bytes as u64
                        || sha256 != format!("{:x}", digest.clone().finalize())
                        || total_rows != output.header.total_rows
                        || total_rows.get() != output.seen
                    {
                        return Err(incomplete());
                    }
                    complete = true;
                }
                Record::Incomplete { code } if code == "EXPORT_LIMIT" && output.is_some() => {
                    return Err(Error::new(
                        "TABLE_WIRE_LIMIT",
                        "the pinned table stream exceeds its byte limit",
                    ));
                }
                _ => return Err(incomplete()),
            }
            if !complete {
                if line.len() > WIRE_LIMIT - bytes {
                    return Err(incomplete());
                }
                bytes += line.len();
                digest.update(&line);
            }
            line.clear();
        }
    }
    if !complete {
        return Err(incomplete());
    }
    let output = output.ok_or_else(incomplete)?;
    Ok((output.header, output.csv))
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
