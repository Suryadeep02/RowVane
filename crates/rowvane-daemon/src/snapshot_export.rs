use rowvane_core::{
    Column, Error, Result, Value,
    durable::{DecimalU64, Id},
    storage::ColdSource,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Write},
    path::Path,
};

mod compare;
mod convert;
mod csv_snapshot;
mod live;
mod pair;
mod report_pair;
mod spool;
mod table_transfer;
pub(crate) mod table_wire;
mod verification;

pub(crate) use compare::{ComparisonChange, ComparisonFormat, KeyedComparison, compare};
pub(crate) use convert::convert;
pub(crate) use csv_snapshot::{SnapshotDestination, convert_snapshot};
pub(crate) use live::{ExportGuard, export_live, wait_for_export};
pub(crate) use report_pair::{
    MAX_REPORT_PAIR_REQUEST_BYTES, REPORT_PAIR_CAPABILITY, REPORT_SNAPSHOTS_ROUTE, ReportView,
    check_report_views, convert_report_pair, export_report_pair, verify_report_pair,
};
pub(crate) use spool::ResultFile;
pub(crate) use table_transfer::export_table_csv;

pub(crate) const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;
const FORMAT: &str = "rowvane-results-v1";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct ExportCut {
    pub(crate) instance_id: Id,
    pub(crate) run_id: Option<String>,
    pub(crate) view_id: Id,
    pub(crate) published_commit: DecimalU64,
    pub(crate) generation: DecimalU64,
}

pub(crate) struct ExportEncoder {
    cut: ExportCut,
    total_rows: usize,
    total_multiplicity: u128,
    written_rows: usize,
    written_multiplicity: u128,
    bytes: usize,
    max_bytes: usize,
    digest: Sha256,
}

#[derive(Debug, Serialize)]
pub(crate) struct Completion {
    kind: &'static str,
    format: &'static str,
    #[serde(flatten)]
    cut: ExportCut,
    total_rows: DecimalU64,
    total_multiplicity: String,
    bytes: DecimalU64,
    sha256: String,
}

impl ExportEncoder {
    pub(crate) fn start(
        cut: ExportCut,
        columns: &[Column],
        total_rows: usize,
        total_multiplicity: u128,
        max_bytes: usize,
    ) -> Result<(Self, Vec<u8>)> {
        #[derive(Serialize)]
        struct Header<'a> {
            kind: &'static str,
            format: &'static str,
            #[serde(flatten)]
            cut: &'a ExportCut,
            columns: &'a [Column],
            total_rows: DecimalU64,
            total_multiplicity: String,
        }

        let mut header = Vec::new();
        line(
            &mut header,
            max_bytes,
            Header {
                kind: "header",
                format: FORMAT,
                cut: &cut,
                columns,
                total_rows: DecimalU64::new(total_rows as u64),
                total_multiplicity: total_multiplicity.to_string(),
            },
        )?;
        let mut digest = Sha256::new();
        digest.update(&header);
        Ok((
            Self {
                cut,
                total_rows,
                total_multiplicity,
                written_rows: 0,
                written_multiplicity: 0,
                bytes: header.len(),
                max_bytes,
                digest,
            },
            header,
        ))
    }

    pub(crate) fn written_rows(&self) -> usize {
        self.written_rows
    }

    pub(crate) fn write_row(
        &mut self,
        output: &mut Vec<u8>,
        values: &[Value],
        count: i128,
    ) -> Result<()> {
        #[derive(Serialize)]
        struct Record<'a> {
            kind: &'static str,
            values: &'a [Value],
            multiplicity: String,
        }

        let weight = self
            .written_multiplicity
            .checked_add(count as u128)
            .filter(|total| *total <= self.total_multiplicity);
        let Some(weight) = weight.filter(|_| count > 0 && self.written_rows < self.total_rows)
        else {
            return Err(incomplete());
        };
        let offset = output.len();
        line(
            output,
            self.max_bytes - self.bytes,
            Record {
                kind: "row",
                values,
                multiplicity: count.to_string(),
            },
        )?;
        let data = &output[offset..];
        self.digest.update(data);
        self.bytes += data.len();
        self.written_rows += 1;
        self.written_multiplicity = weight;
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<Completion> {
        if self.written_rows != self.total_rows
            || self.written_multiplicity != self.total_multiplicity
        {
            return Err(incomplete());
        }
        Ok(Completion {
            kind: "complete",
            format: FORMAT,
            cut: self.cut,
            total_rows: DecimalU64::new(self.total_rows as u64),
            total_multiplicity: self.total_multiplicity.to_string(),
            bytes: DecimalU64::new(self.bytes as u64),
            sha256: format!("{:x}", self.digest.finalize()),
        })
    }
}

fn incomplete() -> Error {
    Error::new(
        "EXPORT_INCOMPLETE",
        "export did not contain the complete snapshot",
    )
}

#[derive(Default)]
pub(crate) struct ExportExpectation<'a> {
    pub(crate) sha256: Option<&'a str>,
    pub(crate) instance_id: Option<Id>,
    pub(crate) view_id: Option<Id>,
    pub(crate) generation: Option<DecimalU64>,
    pub(crate) min_commit: Option<DecimalU64>,
}

pub(crate) fn verify_results(input: &Path, expected: ExportExpectation<'_>) -> Result<Completion> {
    let mut pair = pair::Pair::open(input)?;
    while pair.next()?.is_some() {}
    let completion = pair.finish()?;
    if expected
        .sha256
        .is_some_and(|digest| digest != completion.sha256)
    {
        return Err(Error::new(
            "EXPORT_DIGEST_MISMATCH",
            "verified export does not match the expected SHA-256 digest",
        ));
    }
    let cut = &completion.cut;
    let mismatch = match expected {
        ExportExpectation {
            instance_id: Some(instance),
            ..
        } if instance != cut.instance_id => Some("verified export belongs to another workspace"),
        ExportExpectation {
            view_id: Some(view),
            ..
        } if view != cut.view_id => Some("verified export belongs to another view"),
        ExportExpectation {
            generation: Some(generation),
            ..
        } if generation != cut.generation => {
            Some("verified export has a different view generation")
        }
        ExportExpectation {
            min_commit: Some(minimum),
            ..
        } if minimum > cut.published_commit => {
            Some("verified export predates the minimum published commit")
        }
        _ => None,
    };
    if let Some(reason) = mismatch {
        return Err(Error::new("EXPORT_CUT_MISMATCH", reason));
    }
    Ok(completion)
}

pub(crate) fn export_files(
    source: &ColdSource,
    data_dir: &Path,
    view: Id,
    output: &Path,
) -> std::result::Result<Completion, Box<dyn std::error::Error>> {
    let snapshot = source.snapshot_ref(view.as_str())?;
    let rows = snapshot.result.rows();
    let total = snapshot.result.total_multiplicity()?;
    let cut = ExportCut {
        instance_id: source.instance_id().clone(),
        run_id: None,
        view_id: view.clone(),
        published_commit: DecimalU64::new(snapshot.commit),
        generation: DecimalU64::new(snapshot.generation),
    };
    let (mut export, mut buffer) =
        ExportEncoder::start(cut, snapshot.columns, rows.len(), total, MAX_EXPORT_BYTES)?;
    let mut publication = spool::Publication::new(data_dir, output)?;
    let mut spool = publication.data_file(source.workspace_key().is_some())?;
    for (values, count) in rows {
        export.write_row(&mut buffer, values, *count)?;
        if buffer.len() >= 256 * 1024 {
            spool.write_all(&buffer)?;
            zeroize::Zeroize::zeroize(buffer.as_mut_slice());
            buffer.clear();
        }
    }
    spool.write_all(&buffer)?;
    zeroize::Zeroize::zeroize(buffer.as_mut_slice());
    spool.sync_all()?;
    let complete = export.finish()?;

    let mut manifest = publication.manifest_file()?;
    serde_json::to_writer_pretty(&mut manifest, &complete)?;
    manifest.write_all(b"\n")?;
    manifest.sync_all()?;
    publication.publish(&spool, &manifest)?;
    Ok(complete)
}

fn line(output: &mut Vec<u8>, remaining: usize, value: impl Serialize) -> Result<()> {
    let start = output.len();
    let mut writer = BoundedLine {
        output,
        end: start + remaining,
    };
    if serde_json::to_writer(&mut writer, &value).is_err() || writer.write_all(b"\n").is_err() {
        output.truncate(start);
        return Err(Error::new(
            "EXPORT_LIMIT",
            "snapshot export exceeds the output byte limit",
        ));
    }
    Ok(())
}

struct BoundedLine<'a> {
    output: &'a mut Vec<u8>,
    end: usize,
}

impl io::Write for BoundedLine<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let needed = self.output.len().saturating_add(bytes.len());
        if needed > self.end {
            return Err(io::Error::other("export limit"));
        }
        if needed > self.output.capacity() {
            let capacity = self
                .output
                .capacity()
                .saturating_mul(2)
                .max(needed)
                .min(self.end);
            self.output
                .try_reserve_exact(capacity - self.output.len())
                .map_err(io::Error::other)?;
        }
        self.output.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rowvane_core::{Column, DataType, Identifier, Value, types::DecimalType};
    use serde_json::{Value as Json, json};
    use sha2::{Digest, Sha256};

    fn cut() -> ExportCut {
        ExportCut {
            instance_id: Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e0").unwrap(),
            run_id: None,
            view_id: Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e1").unwrap(),
            published_commit: DecimalU64::new(7),
            generation: DecimalU64::new(2),
        }
    }

    #[test]
    fn export_completes_only_after_the_full_typed_bag_and_hashes_the_exact_bytes() {
        let decimal_type = DecimalType::new(38, 6).unwrap();
        let decimal = "99999999999999999999999999999999.123456";
        let columns = [
            Column {
                name: Identifier::new("sum_minor", false).unwrap(),
                data_type: DataType::Int128,
                nullable: true,
            },
            Column {
                name: Identifier::new("amount", false).unwrap(),
                data_type: DataType::Decimal(decimal_type),
                nullable: true,
            },
        ];
        let (mut export, mut bytes) = ExportEncoder::start(cut(), &columns, 2, 3, 4096).unwrap();
        export
            .write_row(
                &mut bytes,
                &[Value::Int128(None), Value::Decimal(decimal_type, None)],
                2,
            )
            .unwrap();
        export
            .write_row(
                &mut bytes,
                &[
                    Value::Int128(Some(i128::MAX)),
                    Value::parse_decimal(decimal_type, decimal).unwrap(),
                ],
                1,
            )
            .unwrap();
        let records = bytes
            .strip_suffix(b"\n")
            .unwrap()
            .split(|byte| *byte == b'\n')
            .map(|line| serde_json::from_slice::<Json>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(records[0]["kind"], "header");
        assert_eq!(records[0]["published_commit"], "7");
        assert_eq!(records[0]["generation"], "2");
        assert_eq!(records[0]["columns"][0]["data_type"], "int128");
        assert_eq!(records[0]["columns"][1]["data_type"], "decimal(38,6)");
        assert_eq!(
            records[1],
            json!({"kind":"row","values":[{"type":"int128","value":null},{"type":"decimal(38,6)","value":null}],"multiplicity":"2"})
        );
        assert_eq!(records[2]["values"][0]["value"], i128::MAX.to_string());
        assert_eq!(
            records[2]["values"][1],
            json!({"type":"decimal(38,6)","value":decimal})
        );
        let manifest = serde_json::to_value(export.finish().unwrap()).unwrap();
        assert_eq!(manifest["kind"], "complete");
        assert_eq!(manifest["total_rows"], "2");
        assert_eq!(manifest["total_multiplicity"], "3");
        assert_eq!(manifest["bytes"], bytes.len().to_string());
        assert_eq!(manifest["sha256"], format!("{:x}", Sha256::digest(bytes)));
    }

    #[test]
    fn an_interrupted_or_over_limit_export_has_no_completion_manifest() {
        let (export, bytes) = ExportEncoder::start(cut(), &[], 1, 1, 4096).unwrap();
        assert_eq!(export.finish().unwrap_err().code, "EXPORT_INCOMPLETE");
        let (mut export, mut output) =
            ExportEncoder::start(cut(), &[], 1, 1, bytes.len() + 1).unwrap();
        assert_eq!(
            export
                .write_row(&mut output, &[Value::Int64(Some(1))], 1)
                .unwrap_err()
                .code,
            "EXPORT_LIMIT"
        );
        assert_eq!(output, bytes);
        assert_eq!(export.finish().unwrap_err().code, "EXPORT_INCOMPLETE");
    }
}
