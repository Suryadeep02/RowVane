use super::line;
use crate::api::ReadCut;
use rowvane_core::{
    Error, Result, Row,
    database::TableRows,
    durable::{DecimalU64, Id, TableDefinition},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) const CAPABILITY: &str = "table_snapshot_stream";
pub(crate) const FORMAT: &str = "rowvane-table-rows-v1";
pub(crate) const ROW_LIMIT: u64 = 10_000;
pub(crate) const PIN_LIMIT: u64 = 32 * 1024 * 1024;
pub(crate) const WIRE_LIMIT: usize = 64 * 1024 * 1024;
pub(crate) const LINE_LIMIT: usize = 1_048_576;
const CHUNK: usize = 64 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Header {
    pub(crate) cut: ReadCut,
    pub(crate) table_id: Id,
    pub(crate) definition: TableDefinition,
    pub(crate) schema_version: DecimalU64,
    pub(crate) total_rows: DecimalU64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
pub(super) enum Record {
    Header {
        format: String,
        header: Header,
    },
    Row {
        values: Row,
    },
    Complete {
        bytes: DecimalU64,
        sha256: String,
        total_rows: DecimalU64,
    },
    Incomplete {
        code: String,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Frame<'a> {
    Header {
        format: &'static str,
        header: &'a Header,
    },
    Row {
        values: &'a Row,
    },
    Complete {
        bytes: DecimalU64,
        sha256: String,
        total_rows: DecimalU64,
    },
}

pub(crate) struct TableStream {
    pub(crate) header: Header,
    pub(crate) rows: StreamRows,
}

pub(crate) enum StreamRows {
    All(TableRows),
    Range(Vec<Arc<Row>>),
}

impl StreamRows {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::All(rows) => rows.len(),
            Self::Range(rows) => rows.len(),
        }
    }

    fn values(&self) -> Box<dyn Iterator<Item = &Row> + '_> {
        match self {
            Self::All(rows) => Box::new(rows.values()),
            Self::Range(rows) => Box::new(rows.iter().map(Arc::as_ref)),
        }
    }
}

impl TableStream {
    pub(crate) fn start(&self) -> Result<Vec<u8>> {
        let mut header = Vec::new();
        line(
            &mut header,
            LINE_LIMIT,
            Frame::Header {
                format: FORMAT,
                header: &self.header,
            },
        )?;
        Ok(header)
    }

    pub(crate) fn send(self, header: Vec<u8>, mut emit: impl FnMut(Vec<u8>) -> bool) -> Result<()> {
        let mut digest = Sha256::new();
        let mut bytes = header.len();
        digest.update(&header);
        if !emit(header) {
            return Ok(());
        }
        let mut chunk = Vec::new();
        for row in self.rows.values() {
            let start = chunk.len();
            line(
                &mut chunk,
                LINE_LIMIT.min(WIRE_LIMIT - bytes),
                Frame::Row { values: row },
            )?;
            digest.update(&chunk[start..]);
            bytes += chunk.len() - start;
            if chunk.len() >= CHUNK && !emit(std::mem::take(&mut chunk)) {
                return Ok(());
            }
        }
        if !chunk.is_empty() && !emit(chunk) {
            return Ok(());
        }
        let mut footer = Vec::new();
        line(
            &mut footer,
            1_024,
            Frame::Complete {
                bytes: DecimalU64::new(bytes as u64),
                sha256: format!("{:x}", digest.finalize()),
                total_rows: self.header.total_rows,
            },
        )?;
        emit(footer);
        Ok(())
    }
}

pub(super) fn incomplete() -> Error {
    Error::new(
        "TABLE_EXPORT_INCOMPLETE",
        "the table stream ended without verified rows",
    )
}
