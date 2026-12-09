use super::{PublishedRead, ReadCut, Reply, decode, encode_reply, published_reply};
use crate::json_size::wire_size;
use rowvane_core::{
    Error, Result, Row, Value,
    durable::{DecimalU64, Id, TableDefinition},
};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_ROWS: usize = 20;
pub(crate) const MAX_REPLY_BYTES: usize = 1_048_576;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) expected: ReadCut,
    pub(crate) query: Query,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
pub(crate) enum Query {
    Preview,
    Lookup { key: Value },
    Page { after: Option<Value> },
}

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Storage {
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

fn fill_page<'a>(
    selected: &mut Vec<&'a Row>,
    candidates: impl Iterator<Item = &'a Row>,
    mut remaining: usize,
) -> Result<bool> {
    for row in candidates {
        if selected.len() == MAX_ROWS {
            return Ok(true);
        }
        let comma = usize::from(!selected.is_empty());
        let Some(bytes) = remaining
            .checked_sub(comma)
            .and_then(|limit| wire_size(row, limit))
        else {
            return if selected.is_empty() {
                Err(response_limit())
            } else {
                Ok(true)
            };
        };
        remaining -= comma + bytes;
        selected.push(row);
    }
    Ok(false)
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
        if !request.expected.matches(self, run) {
            return Err(Error::new(
                "TABLE_CUT_CHANGED",
                "table read moved to a different cut",
            ));
        }

        let database = self.state.database();
        let schema_version = self.state.table_schema_version(table_id)?;
        let definition = self.state.current_table_definition(table_id)?;
        let search_key = match &request.query {
            Query::Lookup { key } | Query::Page { after: Some(key) } => Some(key),
            Query::Preview | Query::Page { after: None } => None,
        };
        if let Some(key) = search_key {
            let primary = definition
                .columns
                .iter()
                .find(|column| column.column_id == definition.primary_key_column_id)
                .ok_or_else(|| Error::new("INVARIANT_VIOLATION", "table primary key is missing"))?;
            if key.is_null() || key.data_type() != primary.data_type {
                return Err(Error::new(
                    "TABLE_KEY_TYPE",
                    "invalid table inspection key shape",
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
        let remaining =
            MAX_REPLY_BYTES - wire_size(&reply, MAX_REPLY_BYTES).ok_or_else(response_limit)?;
        if self.options.disk_state {
            return Ok(encode_reply(reply));
        }

        let rows = database.table_rows(table_id.as_str())?;
        reply.body.truncated = match &request.query {
            Query::Preview | Query::Page { after: None } => {
                fill_page(&mut reply.body.rows, rows.values(), remaining)?
            }
            Query::Page { after: Some(key) } => {
                fill_page(&mut reply.body.rows, rows.values_after(key), remaining)?
            }
            Query::Lookup { key } => {
                fill_page(&mut reply.body.rows, rows.get(key).into_iter(), remaining)?
            }
        };
        Ok(encode_reply(reply))
    }
}
