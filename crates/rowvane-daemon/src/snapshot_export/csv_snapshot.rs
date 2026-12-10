use super::{
    convert::{csv_field, csv_quoted, csv_value, destination},
    pair::Pair,
    spool::ResultFile,
};
use crate::{
    ingest::{MAX_FILE_BYTES, MAX_TRANSACTION_BYTES, initial_snapshot_manifest},
    json_size::wire_size,
    session::random_id,
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Identifier, Result, Schema, Value,
    database::MAX_MUTATION_BATCH_BYTES,
    durable::{
        DecimalU64, Id, MAX_SOURCE_KEYS, SourceBatch, SourceChange, SourceEvent, StoredColumn,
        TableDefinition,
    },
};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
};

#[cfg(test)]
mod tests;

fn incompatible(message: &str) -> Error {
    Error::new("RESULT_SNAPSHOT_SCHEMA", message)
}

fn multiplicity() -> Error {
    Error::new(
        "RESULT_SNAPSHOT_MULTIPLICITY",
        "CSV snapshot rows must have multiplicity one",
    )
}

fn row_limit() -> Error {
    Error::new(
        "RESULT_SNAPSHOT_LIMIT",
        "a CSV snapshot record exceeds the import limit",
    )
}

pub(crate) struct SnapshotDestination {
    pub(crate) table_id: Id,
    pub(crate) table_name: Identifier,
    pub(crate) source_id: Id,
    pub(crate) batch_rows: Option<usize>,
}

pub(crate) fn convert_snapshot(
    input: &Path,
    output: &Path,
    primary_key: &str,
    target: Option<SnapshotDestination>,
) -> Result<Json> {
    let mut pair = Pair::open(input)?;
    let header = pair.header();
    let primary = header
        .columns
        .iter()
        .position(|column| column.name.as_str() == primary_key)
        .ok_or_else(|| incompatible("select a primary key by its exact result column name"))?;
    let schema = Schema::new(header.columns.clone(), primary).map_err(|_| {
        incompatible(
            "CSV snapshots need source table columns and a non-null INT64 or TEXT primary key",
        )
    })?;
    let total_rows = header.total_rows;
    if total_rows.get() > MAX_SOURCE_KEYS as u64 {
        return Err(Error::new(
            "RESULT_SNAPSHOT_LIMIT",
            "CSV snapshot exceeds the source key limit",
        ));
    }
    if header.total_multiplicity != total_rows.get().to_string() {
        return Err(multiplicity());
    }
    // Reuse a real UUID to measure the worst-sized import envelope for this first file.
    let source = header.cut.view_id.clone();
    let columns = schema
        .columns()
        .iter()
        .map(|column| {
            Ok(StoredColumn {
                column_id: Id::new(&random_id().map_err(destination)?)?,
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let definition = TableDefinition {
        primary_key_column_id: columns[primary].column_id.clone(),
        columns,
        name: match &target {
            Some(target) => target.table_name.clone(),
            None => Identifier::new("snapshot", false)?,
        },
    };
    definition
        .schema()
        .map_err(|_| incompatible("the destination schema is invalid"))?;
    let (table_id, source_id) = target.as_ref().map_or((&source, &source), |target| {
        (&target.table_id, &target.source_id)
    });
    let group_rows = target
        .as_ref()
        .and_then(|target| target.batch_rows)
        .filter(|rows| *rows > 1);
    let mut manifest =
        initial_snapshot_manifest(table_id, source_id, &definition, "0".repeat(64), None).map_err(
            |_| {
                Error::new(
                    "RESULT_SNAPSHOT_LIMIT",
                    "the destination columns exceed the import manifest limit",
                )
            },
        )?;
    let publication = ResultFile::new(output).map_err(destination)?;
    let mut csv = SnapshotCsv::new(BufWriter::new(
        publication.data_file().map_err(destination)?,
    ));
    csv.header(schema.columns())?;

    let mut keys = BTreeSet::new();
    while let Some(row) = pair.next()? {
        if row.multiplicity != "1" {
            return Err(multiplicity());
        }
        schema
            .validate(&row.values)
            .map_err(|_| incompatible("a result row does not fit the source schema"))?;
        if !keys.insert(row.values[primary].clone()) {
            return Err(Error::new(
                "RESULT_SNAPSHOT_DUPLICATE_KEY",
                "several result rows have the same primary key",
            ));
        }
        csv.encode_row(&row.values)?;
        if group_rows.is_none() {
            let offset = if target.is_some() {
                DecimalU64::new(keys.len() as u64)
            } else {
                total_rows
            };
            let schema_version = target.is_none().then_some(DecimalU64::new(u64::MAX));
            check_row_request(&row.values, source_id, offset, schema_version)?;
        }
        csv.write_record()?;
    }
    drop(keys);
    let verified = pair.finish()?;
    let (writer, written, file_sha256) = csv.finish();
    let mut data = writer
        .into_inner()
        .map_err(|error| destination(error.into_error()))?;
    data.sync_all().map_err(destination)?;
    if let Some(max_rows) = group_rows {
        // Run the same planner as prepare-import against the completed private CSV.
        data.seek(SeekFrom::Start(0)).map_err(destination)?;
        let mut bytes = Vec::with_capacity(written as usize);
        Read::by_ref(&mut data)
            .take(written + 1)
            .read_to_end(&mut bytes)
            .map_err(destination)?;
        if bytes.len() as u64 != written || format!("{:x}", Sha256::digest(&bytes)) != file_sha256 {
            return Err(Error::new(
                "EXPORT_DESTINATION",
                "the staged CSV changed before verification",
            ));
        }
        manifest = initial_snapshot_manifest(
            table_id,
            source_id,
            &definition,
            file_sha256.clone(),
            Some((&bytes, max_rows)),
        )?;
    }
    let mut report = json!({
        "format":"csv_snapshot", "published_commit":verified.cut.published_commit,
        "total_rows":verified.total_rows, "primary_key":primary_key, "columns":schema.columns(), "file_sha256":file_sha256,
    });
    if let Some(target) = target {
        manifest["file_sha256"] = json!(file_sha256);
        report["catalog_manifest"] = json!({"format_version":"1",
            "tables":[{"table_id":target.table_id,"definition":definition}],"views":[],
        });
        report["import_manifest"] = manifest;
    }
    publication.publish(&data).map_err(destination)?;
    Ok(report)
}

pub(super) struct SnapshotCsv<W> {
    writer: W,
    record: Vec<u8>,
    written: u64,
    digest: Sha256,
}

impl<W: Write> SnapshotCsv<W> {
    pub(super) fn new(writer: W) -> Self {
        Self {
            writer,
            record: Vec::new(),
            written: 0,
            digest: Sha256::new(),
        }
    }

    pub(super) fn header(&mut self, columns: &[rowvane_core::Column]) -> Result<()> {
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                self.record.push(b',');
            }
            csv_quoted(&mut self.record, column.name.as_str()).map_err(destination)?;
            self.check_record()?;
        }
        self.write_record()
    }

    pub(super) fn row(&mut self, values: &[Value]) -> Result<()> {
        self.encode_row(values)?;
        self.write_record()
    }

    fn encode_row(&mut self, values: &[Value]) -> Result<()> {
        for (index, value) in values.iter().enumerate() {
            if index > 0 {
                self.record.push(b',');
            }
            match value {
                Value::Text(Some(text)) => {
                    csv_quoted(&mut self.record, text).map_err(destination)?
                }
                value if value.is_null() => self.record.extend_from_slice(b"null"),
                value => csv_field(&mut self.record, &csv_value(value)?).map_err(destination)?,
            }
            self.check_record()?;
        }
        Ok(())
    }

    fn check_record(&self) -> Result<()> {
        if self.record.len() > MAX_TRANSACTION_BYTES {
            return Err(row_limit());
        }
        Ok(())
    }

    fn write_record(&mut self) -> Result<()> {
        self.record.extend_from_slice(b"\r\n");
        self.check_record()?;
        let next = self.written + self.record.len() as u64;
        if next > MAX_FILE_BYTES {
            return Err(Error::new(
                "RESULT_SNAPSHOT_LIMIT",
                "CSV snapshot exceeds the input file limit",
            ));
        }
        self.writer.write_all(&self.record).map_err(destination)?;
        self.digest.update(&self.record);
        self.record.clear();
        self.written = next;
        Ok(())
    }

    pub(super) fn finish(self) -> (W, u64, String) {
        (
            self.writer,
            self.written,
            format!("{:x}", self.digest.finalize()),
        )
    }
}

pub(super) fn check_row_request(
    row: &[Value],
    source: &Id,
    offset: DecimalU64,
    schema_version: Option<DecimalU64>,
) -> Result<()> {
    let batch = SourceBatch {
        source_id: source.clone(),
        epoch: DecimalU64::new(1),
        partition: 0,
        offset,
        schema_version,
        events: vec![SourceEvent {
            revision: Some(DecimalU64::new(1)),
            change: SourceChange::Upsert { row: row.to_vec() },
        }],
    };
    if wire_size(&batch, BODY_LIMIT).is_none()
        || wire_size(
            &[batch.events[0].change.mutation(source)],
            MAX_MUTATION_BATCH_BYTES,
        )
        .is_none()
    {
        return Err(row_limit());
    }
    Ok(())
}
