use super::{
    Encoding, MAX_FILE_BYTES, MAX_MANIFEST_BYTES, MAX_TRANSACTION_BYTES, MAX_TRANSACTION_ROWS,
    Manifest, Records, Transactions, live, manifest_document, new_snapshot_manifest,
    open_import_file, read_file,
    records::{invalid, read_csv_fields, snapshot_header, typed_csv_value},
    storage, validate_input, validate_manifest,
};
use crate::{
    api::decode, catalog_apply, session::random_id, snapshot_export::ResultFile,
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Column, DataType, Error, Identifier, Result, Schema,
    durable::{DecimalU64, Id, MAX_SOURCE_KEYS, SourceMode, StoredColumn, TableDefinition},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

const PLAN_KIND: &str = "rowvane-csv-snapshot-plan-v1";
const MAX_PLAN_BYTES: u64 = 256 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SheetSchema {
    name: Identifier,
    primary_key: Identifier,
    columns: Vec<SheetColumn>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SheetColumn {
    name: Identifier,
    #[serde(rename = "type")]
    data_type: DataType,
    nullable: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CsvSnapshotPlan {
    kind: String,
    table_id: Id,
    source_id: Id,
    total_rows: DecimalU64,
    file_sha256: String,
    catalog_manifest: Value,
    import_manifest: Value,
}

pub(crate) struct CheckedCsvSnapshotPlan {
    pub(crate) catalog: catalog_apply::Manifest,
    pub(super) import: Manifest,
    pub(super) table_name: Identifier,
    pub(super) total_rows: DecimalU64,
    pub(super) plan_sha256: String,
}

impl CsvSnapshotPlan {
    pub(crate) fn publish(&self, path: &Path) -> Result<Value> {
        publish_json(self, path)?;
        Ok(json!({
            "table_id":self.table_id,"source_id":self.source_id,
            "total_rows":self.total_rows,"file_sha256":self.file_sha256,
        }))
    }
}

fn publish_json(document: &impl Serialize, path: &Path) -> Result<()> {
    ResultFile::write_json(path, document).map_err(|_| {
        Error::new(
            "SNAPSHOT_PLAN_DESTINATION",
            "could not publish the snapshot document at a new owner-only path",
        )
    })
}

fn sheet_schema(name: Identifier, layout: &Schema) -> Result<SheetSchema> {
    let sheet = SheetSchema {
        name,
        primary_key: layout.columns()[layout.primary_key()].name.clone(),
        columns: layout
            .columns()
            .iter()
            .map(|column| SheetColumn {
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect(),
    };
    crate::json_size::wire_size(&sheet, MAX_MANIFEST_BYTES as usize - 1).ok_or_else(|| {
        Error::new(
            "SNAPSHOT_PLAN_LIMIT",
            "the snapshot schema exceeds its byte limit",
        )
    })?;
    Ok(sheet)
}

pub(crate) fn csv_snapshot_schema(definition: &TableDefinition) -> Result<Value> {
    serde_json::to_value(sheet_schema(
        definition.name.clone(),
        &definition.schema()?,
    )?)
    .map_err(|_| invalid_schema())
}

pub(crate) fn draft_csv_schema(
    input: &Path,
    name: Identifier,
    primary_key: Identifier,
    output: Option<&Path>,
) -> Result<Value> {
    TableDefinition::validate_name(&name)?;
    let mut prefix = Vec::new();
    // Include room for the optional BOM and one byte past the logical-record limit.
    open_import_file(input)?
        .take(MAX_MANIFEST_BYTES + 4)
        .read_to_end(&mut prefix)
        .map_err(|_| storage())?;
    let layout = snapshot_layout(&prefix, &primary_key)?;
    let draft = sheet_schema(name, &layout)?;
    if let Some(path) = output {
        publish_json(&draft, path)?;
    }
    serde_json::to_value(draft).map_err(|_| invalid_schema())
}

fn snapshot_layout(bytes: &[u8], primary_key: &Identifier) -> Result<Schema> {
    let names = snapshot_header(bytes, MAX_MANIFEST_BYTES as usize)?;
    let mut primary = None;
    let mut columns = Vec::with_capacity(names.len());
    for (index, raw_name) in names.iter().enumerate() {
        let column_name = Identifier::new(raw_name, true)?;
        TableDefinition::validate_name(&column_name)?;
        let is_key = &column_name == primary_key;
        if is_key {
            primary = Some(index);
        }
        columns.push(Column {
            name: column_name,
            data_type: DataType::Text,
            nullable: !is_key,
        });
    }
    let primary = primary.ok_or_else(|| {
        Error::new(
            "SNAPSHOT_SCHEMA",
            "the selected primary key is missing from the CSV header",
        )
    })?;
    Schema::new(columns, primary)
}

pub(crate) fn profile_csv_snapshot(
    input: &Path,
    name: Identifier,
    primary_key: Identifier,
    output: Option<&Path>,
    include_key_issues: bool,
) -> Result<Value> {
    TableDefinition::validate_name(&name)?;
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    let layout = snapshot_layout(&bytes, &primary_key)?;
    let primary = layout.primary_key();
    let profile = super::csv_profile::scan(&bytes, layout.clone(), include_key_issues)?;
    let suggested = Schema::new(
        layout
            .columns()
            .iter()
            .zip(&profile.columns)
            .enumerate()
            .map(|(index, (column, stats))| stats.column(&column.name, index == primary))
            .collect(),
        primary,
    )?;
    let decimal = DecimalU64::new;
    let columns = suggested
        .columns()
        .iter()
        .zip(&profile.columns)
        .map(|(column, stats)| {
            json!({
                "name":column.name,"suggested_type":column.data_type,"nullable":column.nullable,
                "null_rows":decimal(stats.nulls),"empty_rows":decimal(stats.empty),
            })
        })
        .collect::<Vec<_>>();
    let key = &profile.columns[primary];
    let mut document = json!({
        "kind":"rowvane-csv-snapshot-profile-v1","total_rows":decimal(profile.rows),"table_name":name,
        "primary_key":{"column":primary_key,"null_rows":decimal(key.nulls),"empty_rows":decimal(key.empty),
            "duplicate_rows":decimal(profile.duplicate_keys)},"columns":columns,
    });
    if include_key_issues {
        document["kind"] = json!("rowvane-csv-snapshot-profile-v2");
        document["key_issues"] = json!(profile.key_issues);
        document["key_issues_truncated"] = json!(profile.key_issues_truncated);
    }
    if let Some(path) = output {
        publish_json(&sheet_schema(name, &suggested)?, path)?;
    }
    Ok(document)
}

pub(crate) fn diagnose_csv_snapshot(schema_path: &Path, input: &Path) -> Result<Value> {
    const MAX_ISSUES: usize = 20;
    let schema_bytes = read_file(schema_path, MAX_MANIFEST_BYTES)?;
    let (name, layout) = reviewed_snapshot_schema(&schema_bytes)?;
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    let mut records = Records::new(&bytes, Encoding::CsvSnapshot, layout.clone())?;
    let mut counts = vec![0_u64; layout.columns().len()];
    let mut issues = Vec::new();
    let (mut rows, mut invalid_rows, mut invalid_cells) = (0_u64, 0_u64, 0_u64);
    let decimal = DecimalU64::new;
    while !records.done() {
        let (line, byte) = (records.line, records.byte);
        if rows >= MAX_SOURCE_KEYS as u64 {
            return Err(invalid(line, byte, "snapshot exceeds the source key limit"));
        }
        let record = records
            .next()?
            .ok_or_else(|| invalid(line, byte, "incomplete snapshot record"))?;
        if records.byte - byte > MAX_TRANSACTION_BYTES {
            return Err(invalid(line, byte, "transaction exceeds the byte limit"));
        }
        let fields = read_csv_fields(record, layout.columns().len(), true)
            .map_err(|error| invalid(line, byte, &error.message))?;
        rows += 1;
        let mut affected = false;
        for (index, (field, column)) in fields.iter().zip(layout.columns()).enumerate() {
            if let Err(kind) = typed_csv_value(field, column) {
                affected = true;
                invalid_cells += 1;
                counts[index] += 1;
                if issues.len() < MAX_ISSUES {
                    issues.push(
                        json!({"line":decimal(line as u64),"byte_offset":decimal(byte as u64),
                        "column":column.name,"kind":kind}),
                    );
                }
            }
        }
        invalid_rows += u64::from(affected);
    }
    let columns = layout.columns().iter().zip(counts).map(|(column, count)| json!({
        "name":column.name,"type":column.data_type,"nullable":column.nullable,"invalid_cells":decimal(count),
    })).collect::<Vec<_>>();
    let report = json!({
        "kind":"rowvane-csv-snapshot-diagnostics-v1",
        "file_sha256":format!("{:x}", Sha256::digest(&bytes)),"file_bytes":decimal(bytes.len() as u64),
        "schema_sha256":format!("{:x}", Sha256::digest(&schema_bytes)),"schema_bytes":decimal(schema_bytes.len() as u64),
        "table_name":name,"primary_key":layout.columns()[layout.primary_key()].name,"columns":columns,
        "total_rows":decimal(rows),"invalid_rows":decimal(invalid_rows),"invalid_cells":decimal(invalid_cells),
        "issues":issues,"issues_truncated":invalid_cells > MAX_ISSUES as u64,
    });
    crate::json_size::wire_size(&report, MAX_PLAN_BYTES as usize - 1).ok_or_else(|| {
        Error::new(
            "SNAPSHOT_PLAN_LIMIT",
            "the snapshot diagnostics exceed the report byte limit",
        )
    })?;
    Ok(report)
}

pub(super) fn reviewed_snapshot_schema(bytes: &[u8]) -> Result<(Identifier, Schema)> {
    let raw: Value = decode(bytes).map_err(|_| invalid_schema())?;
    let sheet: SheetSchema = serde_json::from_value(raw.clone()).map_err(|_| invalid_schema())?;
    // The console reviews JSON objects. Serde also accepts positional struct
    // arrays, so round-trip the decoded shape before producing evidence.
    if serde_json::to_value(&sheet).map_err(|_| invalid_schema())? != raw {
        return Err(invalid_schema());
    }
    TableDefinition::validate_name(&sheet.name)?;
    let primary = sheet
        .columns
        .iter()
        .position(|column| column.name == sheet.primary_key)
        .ok_or_else(invalid_schema)?;
    let columns = sheet
        .columns
        .into_iter()
        .map(|column| {
            TableDefinition::validate_name(&column.name)?;
            Ok(Column {
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((sheet.name, Schema::new(columns, primary)?))
}

pub(crate) fn prepare_csv_snapshot(
    schema_path: &Path,
    input: &Path,
    max_rows: usize,
) -> Result<CsvSnapshotPlan> {
    let schema: SheetSchema =
        decode(&read_file(schema_path, MAX_MANIFEST_BYTES)?).map_err(|_| invalid_schema())?;
    let primary = schema
        .columns
        .iter()
        .position(|column| column.name == schema.primary_key)
        .ok_or_else(invalid_schema)?;
    let columns = schema
        .columns
        .into_iter()
        .map(|column| {
            Ok(StoredColumn {
                column_id: new_id()?,
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let definition = TableDefinition {
        name: schema.name,
        primary_key_column_id: columns[primary].column_id.clone(),
        columns,
    };
    let layout = definition.schema()?;
    let table_id = new_id()?;
    let source_id = new_id()?;
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    let file_sha256 = format!("{:x}", Sha256::digest(&bytes));
    let mut manifest =
        new_snapshot_manifest(&table_id, &source_id, &definition, file_sha256.clone())?;
    let records = Records::new(&bytes, manifest.format, layout)?;
    let transactions = Transactions::new(&manifest, records).check_snapshot_keys();
    let plan = live::plan_groups(transactions, &table_id, max_rows, BODY_LIMIT, 0)?;
    manifest.transaction_rows = plan.transaction_rows;
    let import_manifest = manifest_document(&manifest)?;
    let catalog_manifest = json!({
        "format_version":"1",
        "tables":[{"table_id":table_id,"definition":definition}],
        "views":[],
    });
    crate::json_size::wire_size(&catalog_manifest, BODY_LIMIT - 1).ok_or_else(|| {
        Error::new(
            "SNAPSHOT_PLAN_LIMIT",
            "the generated catalog file exceeds its byte limit",
        )
    })?;
    let plan = CsvSnapshotPlan {
        kind: PLAN_KIND.into(),
        table_id,
        source_id,
        total_rows: DecimalU64::new(plan.total_rows),
        file_sha256,
        catalog_manifest,
        import_manifest,
    };
    crate::json_size::wire_size(&plan, MAX_PLAN_BYTES as usize - 1).ok_or_else(|| {
        Error::new(
            "SNAPSHOT_PLAN_LIMIT",
            "the prepared snapshot plan exceeds its byte limit",
        )
    })?;
    Ok(plan)
}

pub(crate) fn read_csv_snapshot_plan(path: &Path) -> Result<CheckedCsvSnapshotPlan> {
    let bytes = read_file(path, MAX_PLAN_BYTES)?;
    let plan: CsvSnapshotPlan = decode(&bytes).map_err(|_| invalid_plan())?;
    if plan.kind != PLAN_KIND
        || plan.total_rows.get() > MAX_SOURCE_KEYS as u64
        || plan.file_sha256.len() != 64
        || !plan
            .file_sha256
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        || plan.catalog_manifest["format_version"] != "1"
        || plan.import_manifest.get("schema_version").is_some()
    {
        return Err(invalid_plan());
    }
    crate::json_size::wire_size(&plan.catalog_manifest, BODY_LIMIT - 1).ok_or_else(invalid_plan)?;
    crate::json_size::wire_size(&plan.import_manifest, MAX_MANIFEST_BYTES as usize - 1)
        .ok_or_else(invalid_plan)?;
    let catalog_bytes = serde_json::to_vec(&plan.catalog_manifest).map_err(|_| invalid_plan())?;
    let catalog =
        catalog_apply::Manifest::from_bytes(&catalog_bytes).map_err(|_| invalid_plan())?;
    let import: Manifest =
        serde_json::from_value(plan.import_manifest).map_err(|_| invalid_plan())?;
    validate_manifest(&import, "1").map_err(|_| invalid_plan())?;
    let [table] = catalog.tables.as_slice() else {
        return Err(invalid_plan());
    };
    if !catalog.sources.is_empty()
        || !catalog.views.is_empty()
        || table.table_id != plan.table_id
        || import.table_id != plan.table_id
        || import.source_id != plan.source_id
        || import.file_sha256 != plan.file_sha256
        || import.format != Encoding::CsvSnapshot
        || import.mode != SourceMode::Versioned
        || import.partitions != 1
        || import.partition != 0
        || import.epoch.get() != 1
        || import.retention.is_some()
        || import.columns != table.definition.columns
        || import.primary_key_column_id != table.definition.primary_key_column_id
        || import.transaction_rows.as_ref().is_some_and(|groups| {
            groups.is_empty()
                || groups.iter().map(|&rows| rows as u64).sum::<u64>() != plan.total_rows.get()
        })
    {
        return Err(invalid_plan());
    }
    let table_name = table.definition.name.clone();
    Ok(CheckedCsvSnapshotPlan {
        catalog,
        import,
        table_name,
        total_rows: plan.total_rows,
        plan_sha256: format!("{:x}", Sha256::digest(&bytes)),
    })
}

pub(crate) fn review_csv_snapshot(
    plan_path: &Path,
    input: &Path,
    bind_plan: bool,
) -> Result<Value> {
    let plan = read_csv_snapshot_plan(plan_path)?;
    let bytes = read_file(input, MAX_FILE_BYTES)?;
    validate_input(&plan.import, &bytes, "1")?;
    let table = &plan.catalog.tables[0];
    let schema = table.definition.schema()?;
    let records = Records::new(&bytes, plan.import.format, schema.clone())?;
    let mut transactions = Transactions::new(&plan.import, records).check_snapshot_keys();
    let (mut rows, mut batches, mut largest) = (0_u64, 0_u64, 0_u64);
    while let Some(batch) = transactions.next(None)? {
        live::check_request_bounds(&batch, BODY_LIMIT, MAX_TRANSACTION_ROWS as u64)?;
        let count = batch.request.events.len() as u64;
        rows += count;
        batches += 1;
        largest = largest.max(count);
    }
    if plan.total_rows.get() != rows {
        return Err(invalid_plan());
    }
    let layout = sheet_schema(plan.table_name, &schema)?;
    let mut report = json!({
        "kind":"rowvane-csv-snapshot-review-v1",
        "file_sha256":plan.import.file_sha256,
        "file_bytes":DecimalU64::new(bytes.len() as u64),
        "table_name":layout.name,"table_id":plan.import.table_id,"source_id":plan.import.source_id,
        "total_rows":plan.total_rows,"transactions":DecimalU64::new(batches),
        "largest_transaction_rows":DecimalU64::new(largest),
        "primary_key":layout.primary_key,"columns":layout.columns,
    });
    if bind_plan {
        report["kind"] = json!("rowvane-csv-snapshot-review-v2");
        report["plan_sha256"] = json!(plan.plan_sha256);
    }
    Ok(report)
}

fn invalid_plan() -> Error {
    Error::new(
        "SNAPSHOT_PLAN_INPUT",
        "provide an intact prepared CSV plan with matching catalog and import definitions",
    )
}

fn invalid_schema() -> Error {
    Error::new(
        "SNAPSHOT_SCHEMA",
        "provide a name, an exact primary key and ordered typed columns",
    )
}

fn new_id() -> Result<Id> {
    Id::new(&random_id().map_err(|_| {
        Error::new(
            "SNAPSHOT_PLAN_ID",
            "could not generate snapshot plan identifiers",
        )
    })?)
}
