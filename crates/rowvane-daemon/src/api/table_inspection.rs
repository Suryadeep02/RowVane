use super::{EngineAccess, PublishedRead, ReadCut, Reply, decode, encode_reply, published_reply};
use crate::json_size::wire_size;
use crate::snapshot_export::table_wire::{
    Header, LINE_LIMIT, PIN_LIMIT, ROW_LIMIT, StreamRows, TableStream,
};
use rowvane_core::{
    Error, Result, Row, Value,
    durable::{DecimalU64, Id, SourceMode, SourceRetention, TableDefinition},
};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_ROWS: usize = 20;
pub(crate) const MAX_REPLY_BYTES: usize = 1_048_576;
pub(crate) const BOUND_STREAM_CAPABILITY: &str = "source_bound_table_stream";
pub(crate) const BOUND_RANGE_CAPABILITY: &str = "source_bound_table_range";
pub(crate) const EXPORT_REQUEST_BYTES: usize = 64 * 1024;
const BOUND_STREAM_MAX_ROWS: u64 = 1_000;
const MAX_AUDIT_KEY_BYTES: usize = 4_096;

#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum ExportRequest {
    Minimum(ReadCut),
    SourceBound(BoundExport),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BoundExport {
    minimum: ReadCut,
    source: SourceBinding,
    max_rows: DecimalU64,
    range: Option<AuditRange>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuditRange {
    after: Option<Value>,
    through: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceBinding {
    source_id: Id,
    epoch: DecimalU64,
    offset: DecimalU64,
    schema_version: DecimalU64,
}

impl EngineAccess {
    pub(crate) fn pin_table_rows(
        &self,
        table: &Id,
        request: &ExportRequest,
        consent: bool,
    ) -> Result<TableStream> {
        let (minimum, row_limit, binding, range) = match request {
            ExportRequest::Minimum(minimum) => (minimum, ROW_LIMIT, None, None),
            ExportRequest::SourceBound(bound) => {
                let limit = bound.max_rows.get();
                if !(1..=BOUND_STREAM_MAX_ROWS).contains(&limit) {
                    return Err(Error::new(
                        "INVALID_BODY",
                        "source-bound stream row limit must be between 1 and 1000",
                    ));
                }
                (
                    &bound.minimum,
                    limit,
                    Some(&bound.source),
                    bound.range.as_ref(),
                )
            }
        };
        let published = self.published.read().expect("published table root");
        let (root, events) = published
            .as_ref()
            .ok_or_else(|| Error::new("UNAVAILABLE", "no published workspace"))?;
        let commit = root.state.commit();
        if minimum.instance_id != root.instance_id
            || minimum.run_id.as_str() != events.run_id()
            || minimum.published_commit.get() > commit
        {
            return Err(Error::new(
                "TABLE_CUT_CHANGED",
                "the table stream could not pin the requested workspace cut",
            ));
        }
        if root.options.disk_state {
            return Err(Error::new(
                "TABLE_EXPORT_UNSUPPORTED_STORAGE",
                "CSV transfer requires a memory-backed table",
            ));
        }
        if root.options.workspace_key.is_some() && !consent {
            return Err(Error::new(
                "PLAINTEXT_EXPORT_CONFIRMATION",
                "confirm plaintext table export before reading rows",
            ));
        }
        let state = root.state.clone();
        let instance_id = root.instance_id.clone();
        drop(published);
        let schema_version = state.table_schema_version(table)?;
        if let Some(binding) = binding {
            let owner = state.source_for_table(table).filter(|(id, definition)| {
                *id == &binding.source_id
                    && definition.partitions == 1
                    && definition.mode == SourceMode::Versioned
                    && definition.retention == SourceRetention::KeepRows
            });
            let changed = || {
                Error::new(
                    "TABLE_CUT_CHANGED",
                    "audited source binding moved before the table stream",
                )
            };
            if owner.is_none() || schema_version != binding.schema_version {
                return Err(changed());
            }
            let source = state.source_status(&binding.source_id, 0)?;
            if source.partition_ended
                || source.epoch != binding.epoch
                || source.high_water != binding.offset
            {
                return Err(changed());
            }
        }
        let database = state.database();
        let rows = database.table_rows(table.as_str())?;
        if range.is_none() {
            if rows.len() as u64 > row_limit {
                return Err(Error::new(
                    "TABLE_EXPORT_LIMIT",
                    if binding.is_some() {
                        "the table exceeds the requested audit row limit"
                    } else {
                        "the table exceeds the 10,000-row CSV export limit"
                    },
                ));
            }
            if rows.estimated_bytes() > PIN_LIMIT {
                return Err(Error::new(
                    "TABLE_PIN_LIMIT",
                    "the table exceeds the retained row budget for streaming",
                ));
            }
        }
        // The borrowed schema is smaller than the exported definition, which additionally
        // includes the stored column IDs. Refuse a wide table before rebuilding that definition.
        let schema = database.table_schema(table.as_str())?;
        if wire_size(schema.columns(), LINE_LIMIT).is_none() {
            return Err(Error::new(
                "TABLE_PIN_LIMIT",
                "the effective schema exceeds the pinned table header limit",
            ));
        }
        let rows = if let Some(range) = range {
            let kind = schema.columns()[schema.primary_key()].data_type;
            let (after, through) = (range.after.as_ref(), range.through.as_ref());
            if (after.is_none() && through.is_none())
                || after.zip(through).is_some_and(|(lower, upper)| lower > upper)
                || after.into_iter().chain(through).any(|key| {
                    key.is_null() || key.data_type() != kind ||
                        matches!(key, Value::Text(Some(text)) if text.len() > MAX_AUDIT_KEY_BYTES || text.contains('\0'))
                })
            {
                return Err(Error::new("INVALID_BODY", "audit range needs ordered keys of the table primary key type"));
            }
            StreamRows::Range(rows.retain_range(after, through, row_limit as usize, PIN_LIMIT)?)
        } else {
            StreamRows::All(rows.clone())
        };
        let header = Header {
            cut: ReadCut {
                instance_id,
                run_id: minimum.run_id.clone(),
                published_commit: DecimalU64::new(commit),
            },
            table_id: table.clone(),
            definition: state.current_table_definition(table)?,
            schema_version,
            total_rows: DecimalU64::new(rows.len() as u64),
        };
        Ok(TableStream { header, rows })
    }
}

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
