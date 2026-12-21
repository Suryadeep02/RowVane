use super::*;
use crate::{
    session::random_id,
    snapshot_export::{ExportCut, ExportEncoder, MAX_EXPORT_BYTES, verify_results},
};
use rowvane_core::{Column, DataType, Identifier, types::DecimalType};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::PathBuf,
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(random_id().unwrap());
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        Self(root)
    }

    fn pair(
        &self,
        columns: &[Column],
        rows: impl Iterator<Item = (Vec<Value>, i128)>,
        count: usize,
        total: u128,
    ) -> PathBuf {
        let input = self.0.join("verified.ndjson");
        let cut = ExportCut {
            instance_id: Id::new(&random_id().unwrap()).unwrap(),
            run_id: None,
            view_id: Id::new(&random_id().unwrap()).unwrap(),
            published_commit: DecimalU64::new(17),
            generation: DecimalU64::new(1),
            write_lineage: None,
        };
        let mut file = fs::File::create(&input).unwrap();
        let (mut encoder, header) =
            ExportEncoder::start(cut, columns, count, total, MAX_EXPORT_BYTES).unwrap();
        file.write_all(&header).unwrap();
        let mut line = Vec::new();
        for (row, multiplicity) in rows {
            encoder.write_row(&mut line, &row, multiplicity).unwrap();
            file.write_all(&line).unwrap();
            line.clear();
        }
        fs::write(
            self.manifest(),
            serde_json::to_vec(&encoder.finish().unwrap()).unwrap(),
        )
        .unwrap();
        assert!(
            verify_results(&input, Default::default()).is_ok(),
            "test input must be a verified result"
        );
        input
    }

    fn manifest(&self) -> PathBuf {
        self.0.join("verified.ndjson.manifest.json")
    }

    fn rejected(&self, input: &Path, primary: &str, error: &str) {
        let output = self.0.join("rejected.csv");
        assert_eq!(
            convert_snapshot(input, &output, primary, None)
                .unwrap_err()
                .code,
            error
        );
        assert!(!output.exists());
        assert!(fs::read_dir(&self.0).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .as_encoded_bytes()
                .ends_with(b".partial")
        }));
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn column(name: &str, data_type: DataType, nullable: bool) -> Column {
    Column {
        name: Identifier::new(name, true).unwrap(),
        data_type,
        nullable,
    }
}

fn text(value: &str) -> Value {
    Value::Text(Some(value.to_owned()))
}

#[test]
fn snapshot_writer_accepts_exact_file_limit_and_rejects_the_next_record() {
    let mut csv = SnapshotCsv::new(std::io::sink());
    csv.header(&[column("note", DataType::Text, false)])
        .unwrap();
    let header_bytes = b"\"note\"\r\n".len() as u64;
    let max_text_bytes = rowvane_core::types::MAX_TEXT_BYTES;
    let record_bytes = (max_text_bytes * 2 + 4) as u64;
    let available = MAX_FILE_BYTES - header_bytes;
    let long_row = [text(&"\"".repeat(max_text_bytes))];
    for _ in 0..available / record_bytes {
        csv.row(&long_row).unwrap();
    }
    let remainder = available % record_bytes;
    let last = "\"".repeat(((remainder - 4) / 2) as usize);
    csv.row(&[text(&last)]).unwrap();
    assert_eq!(
        csv.row(&[text("")]).unwrap_err().code,
        "RESULT_SNAPSHOT_LIMIT"
    );
    let (_, bytes, digest) = csv.finish();
    assert_eq!(bytes, MAX_FILE_BYTES);
    assert_eq!(digest.len(), 64);
}

#[test]
fn verified_snapshot_requires_a_distinct_base_key_and_multiplicity_one() {
    let fixture = Fixture::new();
    let columns = [
        column("Name", DataType::Text, false),
        column("SKU", DataType::Int64, false),
    ];
    let rows = vec![
        (vec![text("a"), Value::Int64(Some(1))], 1),
        (vec![text("b"), Value::Int64(Some(1))], 1),
    ];
    let input = fixture.pair(&columns, rows.clone().into_iter(), 2, 2);
    fixture.rejected(&input, "SKU", "RESULT_SNAPSHOT_DUPLICATE_KEY");
    fixture.rejected(&input, "sku", "RESULT_SNAPSHOT_SCHEMA");
    let weighted = fixture.pair(&columns, [(rows[0].0.clone(), 2)].into_iter(), 1, 2);
    fixture.rejected(&weighted, "Name", "RESULT_SNAPSHOT_MULTIPLICITY");

    for (key, extra) in [
        (
            column("SKU", DataType::Int64, true),
            column("value", DataType::Bool, false),
        ),
        (
            column("SKU", DataType::Bool, false),
            column("value", DataType::Text, false),
        ),
        (
            column("SKU", DataType::Int64, false),
            column("value", DataType::Int128, false),
        ),
        (
            column("SKU", DataType::Int64, false),
            column(
                "value",
                DataType::Decimal(DecimalType::new(38, 4).unwrap()),
                false,
            ),
        ),
    ] {
        let input = fixture.pair(&[key, extra], std::iter::empty(), 0, 0);
        fixture.rejected(&input, "SKU", "RESULT_SNAPSHOT_SCHEMA");
    }
}

#[test]
fn verified_snapshot_quotes_empty_text_and_preserves_an_occupied_output() {
    let fixture = Fixture::new();
    let columns = [
        column("\u{feff}Name", DataType::Text, false),
        column("note", DataType::Text, true),
    ];
    let rows = [
        (vec![text(""), Value::Text(None)], 1),
        (vec![text("null"), text("\\N")], 1),
    ];
    let input = fixture.pair(&columns, rows.into_iter(), 2, 2);
    let output = fixture.0.join("snapshot.csv");
    let result = convert_snapshot(&input, &output, "\u{feff}Name", None).unwrap();
    assert_eq!(result["format"], "csv_snapshot");
    let bytes = fs::read(&output).unwrap();
    assert_eq!(
        bytes,
        "\"\u{feff}Name\",\"note\"\r\n\"\",null\r\n\"null\",\"\\N\"\r\n".as_bytes()
    );
    assert_eq!(
        fs::metadata(&output).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        convert_snapshot(&input, &output, "\u{feff}Name", None)
            .unwrap_err()
            .code,
        "EXPORT_DESTINATION"
    );
    assert_eq!(fs::read(&output).unwrap(), bytes);

    let mut manifest: Json =
        serde_json::from_slice(&fs::read(fixture.manifest()).unwrap()).unwrap();
    manifest["sha256"] = json!("0".repeat(64));
    fs::write(fixture.manifest(), manifest.to_string()).unwrap();
    let incomplete = super::super::incomplete().code;
    fixture.rejected(&input, "\u{feff}Name", &incomplete);
    assert_eq!(fs::read(&output).unwrap(), bytes);
}

#[test]
fn a_wide_record_or_complete_file_that_would_exceed_import_bounds_is_removed() {
    let fixture = Fixture::new();
    let mut columns = vec![column("sku", DataType::Int64, false)];
    columns.extend((0..12).map(|i| column(&format!("part_{i}"), DataType::Text, false)));
    let mut wide_row = vec![Value::Int64(Some(1))];
    wide_row.extend((0..12).map(|_| text(&"\u{1}".repeat(16_384))));
    let input = fixture.pair(&columns, [(wide_row, 1)].into_iter(), 1, 1);
    fixture.rejected(&input, "sku", "RESULT_SNAPSHOT_LIMIT");

    let columns = [
        column("sku", DataType::Int64, false),
        column("body", DataType::Text, false),
    ];
    let body = "x".repeat(16_384);
    let count = 1_024;
    let rows = (0..count).map(|number| (vec![Value::Int64(Some(number as i64)), text(&body)], 1));
    let input = fixture.pair(&columns, rows, count, count as u128);
    fixture.rejected(&input, "sku", "RESULT_SNAPSHOT_LIMIT");
}

#[test]
fn escaped_column_names_must_fit_the_initial_import_manifest_even_without_rows() {
    let fixture = Fixture::new();
    let columns = [
        column("sku", DataType::Int64, false),
        column(&"\u{1}".repeat(11_000), DataType::Text, true),
    ];
    let input = fixture.pair(&columns, std::iter::empty(), 0, 0);
    fixture.rejected(&input, "sku", "RESULT_SNAPSHOT_LIMIT");
}

#[test]
fn generated_groups_respect_encoded_request_bytes_and_reuse_the_catalog_columns() {
    let fixture = Fixture::new();
    let columns = [
        column("sku", DataType::Int64, false),
        column("note", DataType::Text, false),
    ];
    let body = "\u{1}".repeat(16_384);
    let input = fixture.pair(
        &columns,
        (0..12).map(|key| (vec![Value::Int64(Some(key)), text(&body)], 1)),
        12,
        12,
    );
    let table_id = Id::new("0afb37fc-48d8-422f-a160-000000000001").unwrap();
    let source_id = Id::new("0afb37fc-48d8-422f-a160-000000000002").unwrap();
    let target = |batch_rows| SnapshotDestination {
        table_id: table_id.clone(),
        source_id: source_id.clone(),
        table_name: Identifier::new("imported rows", true).unwrap(),
        batch_rows,
    };
    let output = fixture.0.join("grouped.csv");
    let report = convert_snapshot(&input, &output, "sku", Some(target(Some(1_000)))).unwrap();
    let manifest = &report["import_manifest"];
    assert_eq!(manifest["transaction_rows"], json!([10, 2]));
    assert!(manifest.get("schema_version").is_none());
    let entry = &report["catalog_manifest"]["tables"][0];
    assert_eq!(entry["table_id"], json!(table_id));
    assert_eq!(manifest["table_id"], entry["table_id"]);
    assert_eq!(manifest["columns"], entry["definition"]["columns"]);
    assert_eq!(
        manifest["primary_key_column_id"],
        entry["definition"]["primary_key_column_id"]
    );
    assert_eq!(manifest["source_id"], json!(source_id));
    let bytes = fs::read(&output).unwrap();
    let hash = json!(format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(manifest["file_sha256"], hash);
    assert_eq!(report["file_sha256"], hash);

    let direct = fixture.0.join("one-at-a-time.csv");
    let generated = convert_snapshot(&input, &direct, "sku", Some(target(Some(1)))).unwrap();
    assert!(generated["import_manifest"]["transaction_rows"].is_null());
    assert_eq!(fs::read(direct).unwrap(), bytes);

    let empty = fixture.pair(&columns, std::iter::empty(), 0, 0);
    let header_only = fixture.0.join("empty.csv");
    let generated =
        convert_snapshot(&empty, &header_only, "sku", Some(target(Some(1_000)))).unwrap();
    assert_eq!(generated["total_rows"], "0");
    assert!(generated["import_manifest"]["transaction_rows"].is_null());
    assert_eq!(fs::read(header_only).unwrap(), b"\"sku\",\"note\"\r\n");
}
