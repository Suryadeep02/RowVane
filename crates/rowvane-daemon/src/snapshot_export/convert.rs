use super::{
    MAX_EXPORT_BYTES, incomplete,
    spool::CsvPublication,
    verification::{FOOTER_LIMIT, Verification, parse},
};
use rowvane_core::{Error, Result, Value};
use serde_json::{Value as Json, json};
use std::{
    borrow::Cow,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

pub(crate) fn convert(input: &Path, output: &Path) -> Result<Json> {
    let manifest_path = PathBuf::from({
        let mut path = input.as_os_str().to_os_string();
        path.push(".manifest.json");
        path
    });
    let mut manifest = Vec::new();
    open_input(&manifest_path, FOOTER_LIMIT)?
        .take(FOOTER_LIMIT as u64 + 1)
        .read_to_end(&mut manifest)
        .map_err(|_| incomplete())?;
    let manifest = parse(&manifest, FOOTER_LIMIT)?;

    let mut reader = BufReader::new(open_input(input, MAX_EXPORT_BYTES)?);
    let mut line = Vec::new();
    if !line_at_most(&mut reader, &mut line, MAX_EXPORT_BYTES)? {
        return Err(incomplete());
    }
    let header = parse(&line, MAX_EXPORT_BYTES)?;
    let mut verification = Verification::start(header, &line, MAX_EXPORT_BYTES)?;
    let publication = CsvPublication::new(output).map_err(destination)?;
    let mut writer = BufWriter::new(publication.data_file().map_err(destination)?);
    let mut multiplicity = String::from("rowvane_multiplicity");
    while verification
        .header
        .columns
        .iter()
        .any(|column| column.name.as_str() == multiplicity)
    {
        multiplicity.push('_');
    }
    for column in &verification.header.columns {
        csv_field(&mut writer, column.name.as_str()).map_err(destination)?;
        writer.write_all(b",").map_err(destination)?;
    }
    csv_field(&mut writer, &multiplicity).map_err(destination)?;
    writer.write_all(b"\r\n").map_err(destination)?;

    while line_at_most(
        &mut reader,
        &mut line,
        MAX_EXPORT_BYTES - verification.bytes,
    )? {
        let record = parse(&line, MAX_EXPORT_BYTES)?;
        let row = verification.record(record, &line)?;
        for value in &row.values {
            csv_field(&mut writer, &csv_value(value)?).map_err(destination)?;
            writer.write_all(b",").map_err(destination)?;
        }
        writer
            .write_all(row.multiplicity.as_bytes())
            .map_err(destination)?;
        writer.write_all(b"\r\n").map_err(destination)?;
    }
    let verified = verification.finish(manifest)?;
    let data = writer
        .into_inner()
        .map_err(|error| destination(error.into_error()))?;
    data.sync_all().map_err(destination)?;
    publication.publish(&data).map_err(destination)?;
    Ok(json!({
        "published_commit":verified.cut.published_commit,
        "total_rows":verified.total_rows,
        "total_multiplicity":verified.total_multiplicity,
        "multiplicity_column":multiplicity,
    }))
}

fn open_input(path: &Path, limit: usize) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| incomplete())?;
    let metadata = file.metadata().map_err(|_| incomplete())?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(incomplete());
    }
    Ok(file)
}

fn line_at_most(reader: &mut impl BufRead, line: &mut Vec<u8>, limit: usize) -> Result<bool> {
    line.clear();
    reader
        .take(limit as u64 + 1)
        .read_until(b'\n', line)
        .map_err(|_| incomplete())?;
    if line.len() > limit || (!line.is_empty() && !line.ends_with(b"\n")) {
        return Err(incomplete());
    }
    Ok(!line.is_empty())
}

fn csv_value(value: &Value) -> Result<Cow<'_, str>> {
    if value.is_null() {
        return Ok(Cow::Borrowed(r"\N"));
    }
    if let Value::Text(Some(text)) = value {
        return Ok(if text.starts_with('\\') {
            Cow::Owned(format!("\\{text}"))
        } else {
            Cow::Borrowed(text)
        });
    }
    let mut wire = serde_json::to_value(value).map_err(|_| incomplete())?;
    match wire["value"].take() {
        Json::String(value) => Ok(Cow::Owned(value)),
        Json::Bool(true) => Ok(Cow::Borrowed("true")),
        Json::Bool(false) => Ok(Cow::Borrowed("false")),
        _ => Err(incomplete()),
    }
}

fn csv_field(writer: &mut impl Write, field: &str) -> io::Result<()> {
    if !field.contains([',', '"', '\r', '\n']) {
        return writer.write_all(field.as_bytes());
    }
    writer.write_all(b"\"")?;
    let mut fragments = field.split('"');
    writer.write_all(fragments.next().unwrap_or_default().as_bytes())?;
    for fragment in fragments {
        writer.write_all(b"\"\"")?;
        writer.write_all(fragment.as_bytes())?;
    }
    writer.write_all(b"\"")
}

fn destination(error: io::Error) -> Error {
    Error::new("EXPORT_DESTINATION", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        session::random_id,
        snapshot_export::{ExportCut, ExportEncoder},
    };
    use rowvane_core::{
        Column, DataType, Identifier,
        durable::{DecimalU64, Id},
        types::DecimalType,
    };
    use sha2::{Digest, Sha256};
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, PermissionsExt},
    };

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn conversion_refuses_an_impossible_schema_even_with_a_matching_manifest() {
        let root = Scratch(std::env::temp_dir().join(random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let input = root.0.join("report.ndjson");
        let manifest = root.0.join("report.ndjson.manifest.json");
        let output = root.0.join("report.csv");
        let column = Column {
            name: Identifier::new("id", false).unwrap(),
            data_type: DataType::Int64,
            nullable: false,
        };
        for (columns, commit) in [
            (vec![], 2),
            (vec![column.clone(), column.clone()], 2),
            (vec![column], 0),
        ] {
            let cut = ExportCut {
                instance_id: Id::new(&random_id().unwrap()).unwrap(),
                run_id: None,
                view_id: Id::new(&random_id().unwrap()).unwrap(),
                published_commit: DecimalU64::new(commit),
                generation: DecimalU64::new(1),
            };
            let (encoder, bytes) = ExportEncoder::start(cut, &columns, 0, 0, 4096).unwrap();
            fs::write(&input, bytes).unwrap();
            fs::write(
                &manifest,
                serde_json::to_vec(&encoder.finish().unwrap()).unwrap(),
            )
            .unwrap();
            assert!(
                convert(&input, &output).is_err(),
                "published CSV for an impossible result"
            );
            assert!(!output.exists());
        }
    }

    #[test]
    fn conversion_preserves_typed_fields_and_refuses_invalid_or_occupied_outputs() {
        let root = Scratch(std::env::temp_dir().join(random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let input = root.0.join("report.ndjson");
        let manifest_path = root.0.join("report.ndjson.manifest.json");
        let output = root.0.join("report.csv");
        let decimal = DecimalType::new(38, 6).unwrap();
        let price = "99999999999999999999999999999999.123456";
        let columns = [
            ("id", DataType::Int128, false),
            ("note,text", DataType::Text, true),
            ("price", DataType::Decimal(decimal), false),
            ("rowvane_multiplicity", DataType::Bool, false),
        ]
        .map(|(name, data_type, nullable)| Column {
            name: Identifier::new(name, true).unwrap(),
            data_type,
            nullable,
        });
        let cuts = ExportCut {
            instance_id: Id::new(&random_id().unwrap()).unwrap(),
            run_id: None,
            view_id: Id::new(&random_id().unwrap()).unwrap(),
            published_commit: DecimalU64::new(50),
            generation: DecimalU64::new(2),
        };
        let huge = 9_007_199_254_740_993_i128;
        let (mut encoder, mut bytes) =
            ExportEncoder::start(cuts, &columns, 3, huge as u128 + 2, 4096).unwrap();
        for (index, (note, count)) in [
            (None, huge),
            (Some(""), 1),
            (Some("\\N,\"quoted\"\nsecond"), 1),
        ]
        .into_iter()
        .enumerate()
        {
            let row = [
                Value::Int128(Some(i128::MAX - 2 + index as i128)),
                Value::Text(note.map(str::to_owned)),
                Value::parse_decimal(decimal, price).unwrap(),
                Value::Bool(Some(false)),
            ];
            encoder.write_row(&mut bytes, &row, count).unwrap();
        }
        let manifest = serde_json::to_value(encoder.finish().unwrap()).unwrap();
        fs::write(&input, &bytes).unwrap();
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();

        let summary = convert(&input, &output).unwrap();
        let csv = fs::read_to_string(&output).unwrap();
        assert_eq!(summary["multiplicity_column"], "rowvane_multiplicity_");
        assert_eq!(summary["total_multiplicity"], (huge + 2).to_string());
        assert_eq!(
            csv,
            format!(
                "id,\"note,text\",price,rowvane_multiplicity,rowvane_multiplicity_\r\n{},\\N,{price},false,{huge}\r\n{},{},{price},false,1\r\n{},\"\\\\N,\"\"quoted\"\"\nsecond\",{price},false,1\r\n",
                i128::MAX - 2,
                i128::MAX - 1,
                "",
                i128::MAX,
            )
        );
        assert_eq!(
            fs::metadata(&output).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(convert(&input, &output).is_err());
        assert_eq!(fs::read_to_string(&output).unwrap(), csv);

        let rejected = root.0.join("rejected.csv");
        let mut mismatch = manifest.clone();
        mismatch["published_commit"] = json!("51");
        fs::write(&manifest_path, serde_json::to_vec(&mismatch).unwrap()).unwrap();
        assert!(convert(&input, &rejected).is_err());
        assert!(!rejected.exists());
        fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        fs::write(&input, &bytes[..bytes.len() - 1]).unwrap();
        assert!(convert(&input, &rejected).is_err());
        assert!(!rejected.exists());

        let typed = String::from_utf8(bytes).unwrap().replacen(
            r#""type":"text","value":null"#,
            r#""type":"bool","value":null"#,
            1,
        );
        let mut invalid = manifest;
        invalid["sha256"] = json!(format!("{:x}", Sha256::digest(typed.as_bytes())));
        invalid["bytes"] = json!(typed.len().to_string());
        fs::write(&input, typed).unwrap();
        fs::write(&manifest_path, serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert!(convert(&input, &rejected).is_err());
        assert!(!rejected.exists());
        assert_eq!(fs::read_dir(&root.0).unwrap().count(), 3);
    }
}
