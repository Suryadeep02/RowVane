use super::{Completion, ExportCut, incomplete};
use rowvane_core::{
    Column, Result, Value, canonical,
    durable::{DecimalU64, Id, ViewDefinition},
};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};

pub(super) const FOOTER_LIMIT: usize = 4096;

#[derive(Deserialize, Serialize)]
pub(super) struct Header {
    kind: String,
    format: String,
    #[serde(flatten)]
    pub(super) cut: ExportCut,
    pub(super) columns: Vec<Column>,
    pub(super) total_rows: DecimalU64,
    pub(super) total_multiplicity: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Row {
    #[serde(rename = "kind")]
    _kind: RowKind,
    pub(super) values: Vec<Value>,
    pub(super) multiplicity: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum RowKind {
    Row,
}

pub(super) struct Verification {
    pub(super) header: Header,
    pub(super) rows: u64,
    pub(super) bytes: usize,
    total_weight: u128,
    weight: u128,
    limit: usize,
    digest: Sha256,
    last: Option<Row>,
}

impl Verification {
    pub(super) fn start(document: Json, line: &[u8], limit: usize) -> Result<Self> {
        if line.len() > limit || !line.ends_with(b"\n") {
            return Err(incomplete());
        }
        let header: Header = serde_json::from_value(document.clone()).map_err(|_| incomplete())?;
        if header.kind != "header"
            || header.format != header.cut.format()
            || !header.cut.valid_lineage()
            || header.cut.published_commit.get() == 0
            || header.cut.generation.get() == 0
            || header
                .cut
                .run_id
                .as_ref()
                .is_some_and(|run| Id::new(run).is_err())
            || serde_json::to_value(&header).map_err(|_| incomplete())? != document
        {
            return Err(incomplete());
        }
        ViewDefinition::validate_output_column_names(
            header.columns.iter().map(|column| &column.name),
        )
        .map_err(|_| incomplete())?;
        let total_weight = weight(&header.total_multiplicity)?;
        let mut digest = Sha256::new();
        digest.update(line);
        Ok(Self {
            header,
            rows: 0,
            bytes: line.len(),
            total_weight,
            weight: 0,
            limit,
            digest,
            last: None,
        })
    }

    pub(super) fn record(&mut self, document: Json, line: &[u8]) -> Result<&Row> {
        if line.len() > self.limit.saturating_sub(self.bytes) || !line.ends_with(b"\n") {
            return Err(incomplete());
        }
        let row: Row = serde_json::from_value(document).map_err(|_| incomplete())?;
        let count = weight(&row.multiplicity)?;
        if count == 0
            || count > i128::MAX as u128
            || row.values.len() != self.header.columns.len()
            || !row
                .values
                .iter()
                .zip(&self.header.columns)
                .all(|(value, column)| {
                    value.data_type() == column.data_type && (column.nullable || !value.is_null())
                })
            || self
                .last
                .as_ref()
                .is_some_and(|prior| prior.values >= row.values)
        {
            return Err(incomplete());
        }
        self.rows += 1;
        self.weight = self.weight.checked_add(count).ok_or_else(incomplete)?;
        if self.rows > self.header.total_rows.get() || self.weight > self.total_weight {
            return Err(incomplete());
        }
        self.bytes += line.len();
        self.digest.update(line);
        Ok(self.last.insert(row))
    }

    pub(super) fn finish(self, document: Json) -> Result<Completion> {
        if self.rows != self.header.total_rows.get() || self.weight != self.total_weight {
            return Err(incomplete());
        }
        let expected = Completion {
            kind: "complete",
            format: self.header.cut.format(),
            cut: self.header.cut,
            total_rows: self.header.total_rows,
            total_multiplicity: self.header.total_multiplicity,
            bytes: DecimalU64::new(self.bytes as u64),
            sha256: format!("{:x}", self.digest.finalize()),
        };
        if document != serde_json::to_value(&expected).map_err(|_| incomplete())? {
            return Err(incomplete());
        }
        Ok(expected)
    }
}

pub(super) fn parse(bytes: &[u8], limit: usize) -> Result<Json> {
    let text = std::str::from_utf8(bytes).map_err(|_| incomplete())?;
    canonical::parse_json_with_byte_limit(text, limit).map_err(|_| incomplete())
}

fn weight(value: &str) -> Result<u128> {
    value
        .parse::<u128>()
        .ok()
        .filter(|parsed| parsed.to_string() == value)
        .ok_or_else(incomplete)
}
