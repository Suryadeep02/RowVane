use super::{PublishedRead, Reply, decode, encode_reply, published_reply};
use crate::json_size::wire_size;
use rowvane_core::{
    Error, Result, Row, Value,
    durable::{DecimalU64, Id, TableDefinition},
};
use serde::{Deserialize, Serialize};

const MAX_ROWS: usize = 20;
const MAX_REPLY_BYTES: usize = 1_048_576;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    expected: ExpectedCut,
    query: Query,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedCut {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
enum Query {
    Preview,
    Lookup { key: Value },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Storage {
    Memory,
    Disk,
}

#[derive(Serialize)]
struct Inspection<'a> {
    table_id: &'a Id,
    definition: TableDefinition,
    schema_version: DecimalU64,
    total_rows: DecimalU64,
    storage: Storage,
    rows: Vec<&'a Row>,
    truncated: bool,
}

fn response_limit() -> Error {
    Error::new(
        "RESPONSE_LIMIT",
        "table schema or row exceeds the byte limit",
    )
}

impl PublishedRead {
    pub(super) fn inspect_table(
        &self,
        run: &str,
        request_id: u64,
        table_id: &Id,
        body: &[u8],
    ) -> Result<Reply> {
        let request: Request = decode(body)?;
        let commit = self.state.commit();
        if request.expected.instance_id != self.instance_id
            || request.expected.run_id.as_str() != run
            || request.expected.published_commit.get() != commit
        {
            return Err(Error::new(
                "TABLE_CUT_CHANGED",
                "table read moved to a different cut",
            ));
        }

        let database = self.state.database();
        let schema_version = self.state.table_schema_version(table_id)?;
        let definition = self.state.current_table_definition(table_id)?;
        if let Query::Lookup { key } = &request.query {
            let primary = definition
                .columns
                .iter()
                .find(|column| column.column_id == definition.primary_key_column_id)
                .ok_or_else(|| Error::new("INVARIANT_VIOLATION", "table primary key is missing"))?;
            if key.is_null() || key.data_type() != primary.data_type {
                return Err(Error::new(
                    "TABLE_KEY_TYPE",
                    "invalid table lookup key shape",
                ));
            }
        }
        let total_rows = database.table_row_count(table_id.as_str())?;
        let mut reply = published_reply(
            &self.instance_id,
            commit,
            run,
            request_id,
            Inspection {
                table_id,
                definition,
                schema_version,
                total_rows: DecimalU64::new(total_rows as u64),
                storage: if self.options.disk_state {
                    Storage::Disk
                } else {
                    Storage::Memory
                },
                rows: Vec::new(),
                truncated: false,
            },
        );
        let mut remaining =
            MAX_REPLY_BYTES - wire_size(&reply, MAX_REPLY_BYTES).ok_or_else(response_limit)?;
        if self.options.disk_state {
            return Ok(encode_reply(reply));
        }

        let rows = database.table_rows(table_id.as_str())?;
        let candidates = match &request.query {
            Query::Preview => rows.values().take(MAX_ROWS).collect::<Vec<_>>(),
            Query::Lookup { key } => rows.get(key).into_iter().collect(),
        };
        for row in candidates {
            let comma = usize::from(!reply.body.rows.is_empty());
            let Some(bytes) = remaining
                .checked_sub(comma)
                .and_then(|limit| wire_size(row, limit))
            else {
                if reply.body.rows.is_empty() {
                    return Err(response_limit());
                }
                break;
            };
            remaining -= comma + bytes;
            reply.body.rows.push(row);
        }
        reply.body.truncated =
            matches!(request.query, Query::Preview) && reply.body.rows.len() < total_rows;
        Ok(encode_reply(reply))
    }
}
