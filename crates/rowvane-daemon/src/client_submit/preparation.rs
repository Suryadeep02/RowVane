use super::{
    Batch, Client, input_bytes, open_private_directory, read_session, same_live_session,
    transaction_check_wire, transaction_wire,
};
use crate::{
    api::{ReadCut, decode},
    catalog_apply::{TableSelector, read_definitions},
    snapshot_export::ResultFile,
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Column, Error, Identifier, Result, Row, Schema, Value,
    database::Mutation,
    durable::{
        DecimalU64, Id, MAX_PRODUCERS, ProducerSlotKey, Request, TRANSACTION_CHECK_MAX_OPS,
        request_sha256,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json, json};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    io::{self, Write},
    path::Path,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedBatch {
    format_version: String,
    expected_commit: Option<DecimalU64>,
    mutations: Vec<NamedMutation>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum NamedMutation {
    Insert(NamedRow),
    Upsert(NamedRow),
    Delete { table: Identifier, key: Json },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedRow {
    table: Identifier,
    row: Map<String, Json>,
}

impl NamedMutation {
    fn table(&self) -> &Identifier {
        match self {
            Self::Insert(row) | Self::Upsert(row) => &row.table,
            Self::Delete { table, .. } => table,
        }
    }

    fn bind(self, table: &Id, schema: &Schema, operation: usize) -> Result<Mutation> {
        let table_id = table.as_str().to_owned();
        match self {
            Self::Insert(row) => Ok(Mutation::Insert {
                table_id,
                row: bind_row(row.row, schema, operation)?,
            }),
            Self::Upsert(row) => Ok(Mutation::Upsert {
                table_id,
                row: bind_row(row.row, schema, operation)?,
            }),
            Self::Delete { key, .. } => Ok(Mutation::Delete {
                table_id,
                key: bind_value(key, &schema.columns()[schema.primary_key()], operation)?,
            }),
        }
    }
}

fn bind_row(mut row: Map<String, Json>, schema: &Schema, operation: usize) -> Result<Row> {
    let values = schema
        .columns()
        .iter()
        .map(|column| {
            let value = row.remove(column.name.as_str()).ok_or_else(|| {
                Error::new(
                    "TRANSACTION_PREPARATION_ROW",
                    format!(
                        "mutation {operation} is missing column {:?}",
                        column.name.as_str()
                    ),
                )
            })?;
            bind_value(value, column, operation)
        })
        .collect::<Result<Row>>()?;
    if !row.is_empty() {
        return Err(Error::new(
            "TRANSACTION_PREPARATION_ROW",
            format!("mutation {operation} contains an unknown column"),
        ));
    }
    schema.validate(&values)?;
    Ok(values)
}

fn bind_value(raw: Json, column: &Column, operation: usize) -> Result<Value> {
    let problem = || {
        Error::new(
            "TRANSACTION_PREPARATION_VALUE",
            format!(
                "mutation {operation} column {:?} expects {}{}",
                column.name.as_str(),
                column.data_type,
                if column.nullable { " or null" } else { "" },
            ),
        )
    };
    if raw.is_null() && !column.nullable {
        return Err(problem());
    }
    let value: Value = serde_json::from_value(json!({"type":column.data_type,"value":raw}))
        .map_err(|_| problem())?;
    value.validate().map_err(|_| problem())?;
    Ok(value)
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    cut: ReadCut,
    api_major: u16,
    capabilities: Vec<String>,
    limits: Limits,
}

#[derive(Deserialize)]
struct Limits {
    request_bytes: usize,
    max_batch_ops: DecimalU64,
}

#[derive(Serialize)]
pub(crate) struct Preparation {
    #[serde(flatten)]
    cut: ReadCut,
    operation_count: DecimalU64,
    request_sha256: String,
}

fn body_limit() -> Error {
    Error::new(
        "BODY_LIMIT",
        "the generated transaction exceeds the request limit",
    )
}

fn output_error(_: io::Error) -> Error {
    Error::new(
        "TRANSACTION_PREPARATION_PATH",
        "write the prepared transaction to a new file outside the runtime directory",
    )
}

fn check_wire_size(request: &Request, cut: &ReadCut, limit: usize) -> Result<()> {
    let sequence = DecimalU64::new(u64::MAX);
    let key = ProducerSlotKey {
        slot: MAX_PRODUCERS as u8,
        generation: sequence,
    };
    // Preflight wraps the submit body. Measure the widest slot and cut counters.
    let wire = transaction_wire(request, sequence, &cut.instance_id, Some(key));
    let widest_cut = ReadCut {
        instance_id: cut.instance_id.clone(),
        run_id: cut.run_id.clone(),
        published_commit: sequence,
    };
    if transaction_check_wire(&widest_cut, wire).to_string().len() > limit {
        return Err(body_limit());
    }
    Ok(())
}

pub(crate) async fn prepare_transaction(
    runtime_path: &Path,
    input: &Path,
    output: &Path,
) -> Result<Preparation> {
    let named: NamedBatch = decode(&input_bytes(input, BODY_LIMIT)?)?;
    if named.format_version != "1" {
        return Err(Error::new(
            "TRANSACTION_PREPARATION_FORMAT",
            "prepare-transaction expects a version 1 named mutation file",
        ));
    }
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    let supports = |capability| status.capabilities.iter().any(|item| item == capability);
    let include_sources = supports("source_inventory");
    if status.api_major != 1 || (supports("ordered_sources") && !include_sources) {
        return Err(Error::new(
            "CATALOG_UNAVAILABLE",
            "transaction preparation needs the current table and source catalog",
        ));
    }
    let max_ops = status
        .limits
        .max_batch_ops
        .get()
        .min(TRANSACTION_CHECK_MAX_OPS as u64);
    if named.mutations.len() as u64 > max_ops {
        return Err(Error::new(
            "BATCH_LIMIT",
            "the number of mutations exceeds the workspace's transaction check limit",
        ));
    }
    let (catalog, sources) = read_definitions(
        &client,
        &status.cut.instance_id,
        status.cut.published_commit,
        include_sources,
    )
    .await?;
    let cut = ReadCut {
        published_commit: catalog.published_commit,
        ..status.cut
    };
    if named
        .expected_commit
        .is_some_and(|commit| commit != cut.published_commit)
    {
        return Err(Error::new(
            "CONFLICT",
            "the published commit differs from the transaction's expected commit",
        ));
    }
    let mut batch = Batch {
        expected_commit: named.expected_commit,
        mutations: Vec::with_capacity(named.mutations.len()),
        schema_versions: BTreeMap::new(),
    };
    let mut schemas = BTreeMap::new();
    for (index, mutation) in named.mutations.into_iter().enumerate() {
        let (table, schema) = match schemas.entry(mutation.table().clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let (table, definition, version) =
                    catalog.resolve_table(TableSelector::Name(entry.key().clone()))?;
                if version.get() == 0 || version > cut.published_commit {
                    return Err(Error::new(
                        "CLIENT_PROTOCOL",
                        "invalid effective table schema version",
                    ));
                }
                if sources
                    .as_ref()
                    .is_some_and(|inventory| inventory.owns_table(&table))
                {
                    return Err(Error::new(
                        "SOURCE_OWNS_TABLE",
                        format!(
                            "mutation {} targets a table that uses source ingestion",
                            index + 1
                        ),
                    ));
                }
                batch.schema_versions.insert(table.clone(), version);
                entry.insert((table, definition.schema()?))
            }
        };
        batch
            .mutations
            .push(mutation.bind(table, schema, index + 1)?);
    }

    let mut bytes = serde_json::to_vec(&batch).map_err(|_| body_limit())?;
    bytes.push(b'\n');
    let limit = status.limits.request_bytes.min(BODY_LIMIT);
    if bytes.len() > limit {
        return Err(body_limit());
    }
    let request = batch.into();
    check_wire_size(&request, &cut, limit)?;
    let report = Preparation {
        cut,
        operation_count: DecimalU64::new(request.operations.len() as u64),
        request_sha256: request_sha256(&request)?,
    };
    let publication = ResultFile::new_outside(output, &[&runtime.folder]).map_err(output_error)?;
    let mut file = publication.data_file().map_err(output_error)?;
    file.write_all(&bytes).map_err(output_error)?;
    file.sync_all().map_err(output_error)?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed before publishing the prepared transaction",
        ));
    }
    publication.publish(&file).map_err(output_error)?;
    Ok(report)
}
