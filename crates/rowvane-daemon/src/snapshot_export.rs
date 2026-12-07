use rowvane_core::{
    Column, Error, Result, Value,
    durable::{DecimalU64, Id},
    storage::ColdSource,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

pub(crate) const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;
const FORMAT: &str = "rowvane-results-v1";

#[derive(Clone, Debug, Serialize)]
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

pub(crate) fn export_files(
    source: &ColdSource,
    data_dir: &Path,
    view: Id,
    output: &Path,
) -> std::result::Result<Completion, Box<dyn std::error::Error>> {
    let name = output.file_name().ok_or("provide a new result filename")?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    if parent.starts_with(data_dir.canonicalize()?) {
        return Err("export must be outside the engine data directory".into());
    }
    let target = parent.join(name);
    let mut manifest_name = name.to_os_string();
    manifest_name.push(".manifest.json");
    let manifest_path = parent.join(manifest_name);
    for path in [&target, &manifest_path] {
        match fs::symlink_metadata(path) {
            Ok(_) => return Err("export needs new data and manifest paths".into()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }

    let snapshot = source.snapshot_ref(view.as_str())?;
    let rows = snapshot.result.rows();
    let total = rows
        .values()
        .try_fold(0_u128, |sum, count| sum.checked_add(*count as u128))
        .ok_or_else(|| Error::new("NUMERIC_OVERFLOW", "snapshot total multiplicity overflow"))?;
    let cut = ExportCut {
        instance_id: source.instance_id().clone(),
        run_id: None,
        view_id: view.clone(),
        published_commit: DecimalU64::new(snapshot.commit),
        generation: DecimalU64::new(snapshot.generation),
    };
    let (mut export, mut buffer) =
        ExportEncoder::start(cut, snapshot.columns, rows.len(), total, MAX_EXPORT_BYTES)?;
    let mut spool = PrivateSpool::new(&parent)?;
    for (values, count) in rows {
        export.write_row(&mut buffer, values, *count)?;
        if buffer.len() >= 256 * 1024 {
            spool.file.write_all(&buffer)?;
            buffer.clear();
        }
    }
    spool.file.write_all(&buffer)?;
    spool.file.sync_all()?;
    let complete = export.finish()?;

    let mut manifest = PrivateSpool::new(&parent)?;
    serde_json::to_writer_pretty(&mut manifest.file, &complete)?;
    manifest.file.write_all(b"\n")?;
    manifest.file.sync_all()?;
    let output_directory = File::open(parent)?;
    fs::hard_link(&spool.path, &target)?;
    output_directory.sync_all()?;
    fs::hard_link(&manifest.path, &manifest_path).map_err(|error| {
        io::Error::new(
            error.kind(),
            "export data was written, but the completion manifest could not be installed",
        )
    })?;
    output_directory.sync_all()?;
    Ok(complete)
}

struct PrivateSpool {
    file: File,
    path: PathBuf,
}

impl PrivateSpool {
    fn new(parent: &Path) -> io::Result<Self> {
        let path = parent.join(format!(
            ".rowvane-export-{}.partial",
            crate::session::random_id()?
        ));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        Ok(Self { file, path })
    }
}

impl Drop for PrivateSpool {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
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
    use rowvane_core::{Column, DataType, Identifier, Value};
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
        let columns = [Column {
            name: Identifier::new("amount", false).unwrap(),
            data_type: DataType::Int128,
            nullable: true,
        }];
        let (mut export, mut bytes) = ExportEncoder::start(cut(), &columns, 2, 3, 4096).unwrap();
        export
            .write_row(&mut bytes, &[Value::Int128(None)], 2)
            .unwrap();
        export
            .write_row(&mut bytes, &[Value::Int128(Some(i128::MAX))], 1)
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
        assert_eq!(
            records[1],
            json!({"kind":"row","values":[{"type":"int128","value":null}],"multiplicity":"2"})
        );
        assert_eq!(records[2]["values"][0]["value"], i128::MAX.to_string());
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
