use super::{bad_bundle, consume_archive, verify_location};
use crate::{
    api::ReadCut,
    gateway::GatewayDirectory,
    snapshot_export::{
        Completion, MAX_EXPORT_BYTES,
        convert::{destination, write_csv},
        report_pair::{ReportCompletion, ReportMember, write_json},
        spool::ReportDirectory,
    },
};
use rowvane_core::{Result, durable::DecimalU64};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr,
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

#[derive(Serialize)]
pub(crate) struct CsvPairCompletion {
    kind: &'static str,
    format: &'static str,
    #[serde(flatten)]
    cut: ReadCut,
    reports: [CsvReport; 2],
}

#[derive(Serialize)]
struct CsvReport {
    #[serde(flatten)]
    file: CsvFile,
    source: Completion,
}

#[derive(Serialize)]
struct CsvFile {
    file: String,
    bytes: DecimalU64,
    sha256: String,
    multiplicity_column: String,
}

pub(crate) fn convert_report_pair(
    input: &Path,
    name: &OsStr,
    expected_request: Option<&Path>,
) -> Result<CsvPairCompletion> {
    let archive = GatewayDirectory::open(input).map_err(|_| bad_bundle())?;
    let mut publication = ReportDirectory::beside_archive(&archive, name).map_err(destination)?;
    let (verified, [first, second]) = consume_archive(input, &archive, expected_request, |pair| {
        let file = format!("{}.csv", pair.header().cut.view_id.as_str());
        let mut writer = BufWriter::new(CsvWriter {
            file: publication.file(&file).map_err(destination)?,
            sha256: Sha256::new(),
            bytes: 0,
        });
        let (source, multiplicity_column) = write_csv(pair, &mut writer)?;
        let encoded = writer
            .into_inner()
            .map_err(|error| destination(error.into_error()))?;
        Ok((
            source,
            CsvFile {
                file,
                bytes: DecimalU64::new(encoded.bytes as u64),
                sha256: format!("{:x}", encoded.sha256.finalize()),
                multiplicity_column,
            },
        ))
    })?;
    let ReportCompletion {
        cut,
        reports:
            [
                ReportMember {
                    completion: first_source,
                    ..
                },
                ReportMember {
                    completion: second_source,
                    ..
                },
            ],
        ..
    } = verified;
    let complete = CsvPairCompletion {
        kind: "complete",
        format: "rowvane-report-pair-csv-v1",
        cut,
        reports: [
            CsvReport {
                file: first,
                source: first_source,
            },
            CsvReport {
                file: second,
                source: second_source,
            },
        ],
    };
    write_json(publication.file("complete.json"), &complete)?;
    verify_location(input, &archive)?;
    publication.publish().map_err(destination)?;
    Ok(complete)
}

struct CsvWriter {
    file: File,
    sha256: Sha256,
    bytes: usize,
}

impl Write for CsvWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.len() > MAX_EXPORT_BYTES.saturating_sub(self.bytes) {
            return Err(io::Error::other(
                "CSV output exceeds the per-report byte limit",
            ));
        }
        let written = self.file.write(buffer)?;
        self.sha256.update(&buffer[..written]);
        self.bytes += written;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_member_does_not_hash_or_write_bytes_beyond_the_output_limit() {
        let path = std::env::temp_dir().join(crate::session::random_id().unwrap());
        let mut writer = CsvWriter {
            file: File::create_new(&path).unwrap(),
            sha256: Sha256::new(),
            bytes: MAX_EXPORT_BYTES - 2,
        };
        writer.write_all(b"ab").unwrap();
        assert!(writer.write_all(b"c").is_err());
        assert_eq!(writer.bytes, MAX_EXPORT_BYTES);
        assert_eq!(writer.sha256.finalize(), Sha256::digest(b"ab"));
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(bytes, b"ab");
    }
}
