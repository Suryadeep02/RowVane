use super::{
    BagRow, EngineAccess, Envelope, ReadCut, Reply, decode, encode_reply, published_reply,
};
use crate::json_size::wire_size;
use rowvane_core::{Column, Error, Result, durable::DecimalU64};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) const MAX_QUERY_PREVIEW_ROWS: usize = 20;
pub(crate) const MAX_QUERY_PREVIEW_BYTES: usize = 1_048_576;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    expected: ReadCut,
    sql: String,
}

#[derive(Serialize)]
struct Preview<'a> {
    columns: Vec<Column>,
    total_rows: DecimalU64,
    total_multiplicity: String,
    rows: Vec<BagRow<'a>>,
    truncated: bool,
}

fn response_limit() -> Error {
    Error::new(
        "RESPONSE_LIMIT",
        "preview schema or row exceeds the byte limit",
    )
}

impl EngineAccess {
    pub(super) fn preview_query(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self
            .read_evaluation
            .try_lock()
            .map_err(|_| Error::new("QUERY_PREVIEW_BUSY", "another preview is evaluating"))?;
        let Request { expected, sql } = decode(&command.body)?;
        let state = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            if !expected.matches(root, events.run_id()) {
                return Err(Error::new(
                    "QUERY_CUT_CHANGED",
                    "query preview moved to a different cut",
                ));
            }
            Arc::clone(&root.state)
        };
        let preview = state
            .preview_query(&sql)
            .map_err(|error| match error.code.as_str() {
                "WORK_LIMIT" | "MEMORY_LIMIT" | "GROUP_LIMIT" | "DELTA_LIMIT" => Error::new(
                    "QUERY_PREVIEW_LIMIT",
                    "query exceeded its evaluation budget",
                ),
                _ => error,
            })?;
        drop(state);
        let total_rows = preview.result.rows().len();
        let mut document = published_reply(
            &expected.instance_id,
            expected.published_commit.get(),
            expected.run_id.as_str(),
            command.id,
            Preview {
                columns: preview.columns,
                total_rows: DecimalU64::new(total_rows as u64),
                total_multiplicity: preview.result.total_multiplicity()?.to_string(),
                rows: Vec::new(),
                truncated: false,
            },
        );
        let mut remaining = MAX_QUERY_PREVIEW_BYTES
            - wire_size(&document, MAX_QUERY_PREVIEW_BYTES).ok_or_else(response_limit)?;
        for (values, multiplicity) in preview.result.rows().iter().take(MAX_QUERY_PREVIEW_ROWS) {
            let row = BagRow {
                values,
                multiplicity: multiplicity.to_string(),
            };
            let comma = usize::from(!document.body.rows.is_empty());
            let Some(bytes) = remaining
                .checked_sub(comma)
                .and_then(|limit| wire_size(&row, limit))
            else {
                if document.body.rows.is_empty() {
                    return Err(response_limit());
                }
                break;
            };
            remaining -= comma + bytes;
            document.body.rows.push(row);
        }
        document.body.truncated = document.body.rows.len() < total_rows;
        Ok(encode_reply(document))
    }
}
