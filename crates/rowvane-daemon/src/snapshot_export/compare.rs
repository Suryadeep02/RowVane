use super::{
    MAX_EXPORT_BYTES,
    convert::{csv_column_name, csv_field, csv_value},
    pair::Pair,
    spool::ResultFile,
    verification::Row,
};
use crate::catalog_apply::SourceLineage;
use rowvane_core::{
    Column, DataType, Error, Result, Value,
    durable::{DecimalU64, Id},
};
use serde::Serialize;
use serde_json::{Value as Json, json};
use std::{
    borrow::Cow,
    cmp::Ordering,
    io::{self, BufWriter, Write},
    path::Path,
};

const FORMAT: &str = "rowvane-result-diff-v1";
const KEYED_FORMAT: &str = "rowvane-keyed-result-diff-v1";

#[derive(Clone, Copy)]
pub(crate) enum ComparisonFormat {
    Ndjson,
    Csv,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ComparisonChange {
    Added,
    Removed,
    Updated,
}

impl ComparisonChange {
    fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Removed => "removed",
            Self::Updated => "updated",
        }
    }
}

pub(crate) struct KeyedComparison<'a> {
    pub(crate) name: &'a str,
    pub(crate) change: Option<ComparisonChange>,
}

#[derive(Serialize)]
struct Header<'a> {
    kind: &'static str,
    format: &'static str,
    instance_id: &'a Id,
    view_id: &'a Id,
    generation: DecimalU64,
    before_commit: DecimalU64,
    after_commit: DecimalU64,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_lineage: Option<&'a SourceLineage>,
    columns: &'a [Column],
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_key: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    change: Option<ComparisonChange>,
}

#[derive(Serialize)]
struct Change<'a> {
    kind: &'static str,
    values: &'a [Value],
    before: &'a str,
    after: &'a str,
}

#[derive(Serialize)]
struct KeyedChange<'a> {
    kind: &'static str,
    op: ComparisonChange,
    key: &'a Value,
    before: Option<&'a [Value]>,
    after: Option<&'a [Value]>,
}

pub(crate) fn compare(
    before: &Path,
    after: &Path,
    output: &Path,
    format: ComparisonFormat,
    key: Option<KeyedComparison<'_>>,
) -> Result<Json> {
    let mut before = Pair::open(before)?;
    let mut after = Pair::open(after)?;
    let left = before.header();
    let right = after.header();
    if left.cut.instance_id != right.cut.instance_id
        || left.cut.view_id != right.cut.view_id
        || left.cut.generation != right.cut.generation
        || left.columns != right.columns
        || left.cut.published_commit > right.cut.published_commit
    {
        return Err(Error::new(
            "COMPARE_CUT_MISMATCH",
            "select two results for the same workspace, view, generation and schema in commit order",
        ));
    }
    if left.cut.write_lineage != right.cut.write_lineage {
        return Err(Error::new(
            "COMPARE_LINEAGE_MISMATCH",
            "select two lineage-aware results from the same write lineage, or two legacy results with unknown lineage",
        ));
    }
    let write_lineage = left.cut.write_lineage.clone();
    let primary_key = key.as_ref().map(|key| key.name);
    let filter = key.and_then(|key| key.change);
    if let Some(key) = primary_key
        && !left.columns.first().is_some_and(|column| {
            column.name.as_str() == key
                && !column.nullable
                && matches!(column.data_type, DataType::Int64 | DataType::Text)
        })
    {
        return Err(Error::new(
            "COMPARE_KEY_SCHEMA",
            "the key must be the first result column with a non-null INT64 or TEXT type",
        ));
    }
    let keyed = primary_key.is_some();
    let before_commit = left.cut.published_commit;
    let after_commit = right.cut.published_commit;
    let publication = ResultFile::new(output).map_err(destination)?;
    let mut stream = Output {
        writer: BufWriter::new(publication.data_file().map_err(destination)?),
        remaining: MAX_EXPORT_BYTES,
        exceeded: false,
        format,
    };
    let csv_columns = stream.header(Header {
        kind: "header",
        format: if keyed { KEYED_FORMAT } else { FORMAT },
        instance_id: &left.cut.instance_id,
        view_id: &left.cut.view_id,
        generation: left.cut.generation,
        before_commit,
        after_commit,
        write_lineage: write_lineage.as_ref(),
        columns: &left.columns,
        primary_key,
        change: filter,
    })?;

    let mut prior_left_key = None;
    let mut prior_right_key = None;
    let mut left = next_row(&mut before, &mut prior_left_key, keyed)?;
    let mut right = next_row(&mut after, &mut prior_right_key, keyed)?;
    let mut added = 0_u64;
    let mut removed = 0_u64;
    let mut updated = 0_u64;
    let mut selected = 0_u64;
    while left.is_some() || right.is_some() {
        let order = match (left, right) {
            (Some(left), Some(right)) if keyed => left.values[0].cmp(&right.values[0]),
            (Some(left), Some(right)) => left.values.cmp(&right.values),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => unreachable!("at least one row is present"),
        };
        let (older, newer) = match order {
            Ordering::Less => (left, None),
            Ordering::Greater => (None, right),
            Ordering::Equal => (left, right),
        };
        let changed = match (older, newer) {
            (Some(older), Some(newer)) => {
                older.multiplicity != newer.multiplicity || (keyed && older.values != newer.values)
            }
            _ => true,
        };
        if changed {
            if before_commit == after_commit {
                return Err(equal_cut_mismatch());
            }
            let (op, count) = match order {
                Ordering::Less => (ComparisonChange::Removed, &mut removed),
                Ordering::Greater => (ComparisonChange::Added, &mut added),
                Ordering::Equal => (ComparisonChange::Updated, &mut updated),
            };
            *count += 1;
            if filter.is_none_or(|change| change == op) {
                stream.change(older, newer, keyed.then_some(op))?;
                selected += 1;
            }
        }
        if order != Ordering::Greater {
            left = next_row(&mut before, &mut prior_left_key, keyed)?;
        }
        if order != Ordering::Less {
            right = next_row(&mut after, &mut prior_right_key, keyed)?;
        }
    }
    before.finish()?;
    after.finish()?;
    let data = stream
        .writer
        .into_inner()
        .map_err(|error| destination(error.into_error()))?;
    data.sync_all().map_err(destination)?;
    publication.publish(&data).map_err(destination)?;
    let mut report = json!({
        "before_commit":before_commit,
        "after_commit":after_commit,
        "added_rows":DecimalU64::new(added),
        "removed_rows":DecimalU64::new(removed),
    });
    if let Some(lineage) = write_lineage {
        report["write_lineage"] = json!(lineage);
    }
    if let Some(key) = primary_key {
        report["primary_key"] = json!(key);
        report["updated_rows"] = json!(DecimalU64::new(updated));
    } else {
        report["changed_multiplicities"] = json!(DecimalU64::new(updated));
    }
    if let Some(filter) = filter {
        report["change"] = json!(filter);
        report["selected_rows"] = json!(DecimalU64::new(selected));
    }
    if let Some([before_column, after_column]) = csv_columns {
        report["before_multiplicity_column"] = json!(before_column);
        report["after_multiplicity_column"] = json!(after_column);
    }
    Ok(report)
}

fn next_row<'a>(
    pair: &'a mut Pair,
    previous_key: &mut Option<Value>,
    keyed: bool,
) -> Result<Option<&'a Row>> {
    let row = pair.next()?;
    if keyed && let Some(row) = row {
        let key = &row.values[0];
        if row.multiplicity != "1" || previous_key.as_ref() == Some(key) {
            return Err(Error::new(
                "COMPARE_KEY_ROWS",
                "key matching requires one row per key in each result",
            ));
        }
        *previous_key = Some(key.clone());
    }
    Ok(row)
}

fn equal_cut_mismatch() -> Error {
    Error::new(
        "COMPARE_CUT_MISMATCH",
        "the same published cut contains different result rows",
    )
}

fn destination(error: io::Error) -> Error {
    Error::new("EXPORT_DESTINATION", error.to_string())
}

struct Output<W> {
    writer: W,
    remaining: usize,
    exceeded: bool,
    format: ComparisonFormat,
}

impl<W: Write> Output<W> {
    fn header(&mut self, header: Header<'_>) -> Result<Option<[String; 2]>> {
        match (self.format, header.primary_key) {
            (ComparisonFormat::Ndjson, _) => {
                self.record(header)?;
                Ok(None)
            }
            (ComparisonFormat::Csv, Some(key)) => {
                let fields = [Cow::Borrowed("change"), Cow::Owned(format!("key.{key}"))]
                    .into_iter()
                    .chain(["before", "after"].into_iter().flat_map(|side| {
                        header.columns[1..].iter().map(move |column| {
                            Cow::Owned(format!("{side}.{}", column.name.as_str()))
                        })
                    }));
                self.csv_row(fields.map(Ok))?;
                Ok(None)
            }
            (ComparisonFormat::Csv, None) => {
                let names = [
                    csv_column_name(header.columns, "rowvane_before_multiplicity"),
                    csv_column_name(header.columns, "rowvane_after_multiplicity"),
                ];
                let fields = header
                    .columns
                    .iter()
                    .map(|column| column.name.as_str())
                    .chain(names.iter().map(String::as_str));
                self.csv_row(fields.map(|field| Ok(Cow::Borrowed(field))))?;
                Ok(Some(names))
            }
        }
    }

    fn change(
        &mut self,
        before: Option<&Row>,
        after: Option<&Row>,
        op: Option<ComparisonChange>,
    ) -> Result<()> {
        let row = before.or(after).expect("at least one row changed");
        if let Some(op) = op {
            let change = KeyedChange {
                kind: "change",
                op,
                key: &row.values[0],
                before: before.map(|side| side.values.as_slice()),
                after: after.map(|side| side.values.as_slice()),
            };
            return match self.format {
                ComparisonFormat::Ndjson => self.record(change),
                ComparisonFormat::Csv => self.csv_row(
                    [Ok(Cow::Borrowed(change.op.as_str())), csv_value(change.key)]
                        .into_iter()
                        .chain(csv_side(change.before, row.values.len()))
                        .chain(csv_side(change.after, row.values.len())),
                ),
            };
        }
        self.bag_change(Change {
            kind: "change",
            values: &row.values,
            before: before.map_or("0", |row| row.multiplicity.as_str()),
            after: after.map_or("0", |row| row.multiplicity.as_str()),
        })
    }

    fn bag_change(&mut self, change: Change<'_>) -> Result<()> {
        match self.format {
            ComparisonFormat::Ndjson => self.record(change),
            ComparisonFormat::Csv => self.csv_row(
                change.values.iter().map(csv_value).chain(
                    [change.before, change.after]
                        .into_iter()
                        .map(|field| Ok(Cow::Borrowed(field))),
                ),
            ),
        }
    }

    fn csv_row<'a>(&mut self, fields: impl Iterator<Item = Result<Cow<'a, str>>>) -> Result<()> {
        for (index, field) in fields.enumerate() {
            let field = field?;
            if index != 0 {
                self.write_all(b",")
                    .map_err(|error| self.write_error(error))?;
            }
            csv_field(self, &field).map_err(|error| self.write_error(error))?;
        }
        self.write_all(b"\r\n")
            .map_err(|error| self.write_error(error))
    }

    fn record(&mut self, record: impl Serialize) -> Result<()> {
        let result = serde_json::to_writer(&mut *self, &record)
            .map_err(io::Error::other)
            .and_then(|()| self.write_all(b"\n"));
        result.map_err(|error| self.write_error(error))
    }

    fn write_error(&self, error: io::Error) -> Error {
        if self.exceeded {
            Error::new(
                "EXPORT_LIMIT",
                "result comparison exceeds the output byte limit",
            )
        } else {
            destination(error)
        }
    }
}

fn csv_side(values: Option<&[Value]>, width: usize) -> impl Iterator<Item = Result<Cow<'_, str>>> {
    (1..width)
        .map(move |index| values.map_or(Ok(Cow::Borrowed("")), |values| csv_value(&values[index])))
}

impl<W: Write> Write for Output<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            self.exceeded = true;
            return Err(io::Error::other("comparison exceeds byte limit"));
        }
        let written = self.writer.write(bytes)?;
        self.remaining -= written;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        session::random_id,
        snapshot_export::{ExportCut, ExportEncoder},
    };
    use rowvane_core::{DataType, Identifier, types::DecimalType};
    use std::{
        fs,
        os::unix::fs::{DirBuilderExt, PermissionsExt},
        path::PathBuf,
    };

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_pair(path: &Path, cut: ExportCut, columns: &[Column], rows: &[(Option<&str>, i128)]) {
        let rows = rows
            .iter()
            .map(|&(note, count)| {
                (
                    [
                        Value::Text(note.map(str::to_owned)),
                        Value::Int128(Some(i128::MAX)),
                    ],
                    count,
                )
            })
            .collect::<Vec<_>>();
        write_rows(path, cut, columns, &rows);
    }

    fn write_rows<const N: usize>(
        path: &Path,
        cut: ExportCut,
        columns: &[Column],
        rows: &[([Value; N], i128)],
    ) {
        let (mut encoder, mut bytes) = ExportEncoder::start(
            cut,
            columns,
            rows.len(),
            rows.iter().map(|(_, weight)| *weight as u128).sum(),
            4096,
        )
        .unwrap();
        for (values, count) in rows {
            encoder.write_row(&mut bytes, values, *count).unwrap();
        }
        let mut manifest = path.as_os_str().to_os_string();
        manifest.push(".manifest.json");
        fs::write(path, bytes).unwrap();
        fs::write(
            PathBuf::from(manifest),
            serde_json::to_vec(&encoder.finish().unwrap()).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn comparison_rejects_different_authorities_and_guard_digests_of_the_same_kind() {
        let root = Scratch(std::env::temp_dir().join(random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let before = root.0.join("before");
        let after = root.0.join("after");
        let denied = root.0.join("denied");
        let columns = [Column {
            name: Identifier::new("item", false).unwrap(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let rows = [([Value::Int64(Some(1))], 1)];
        let mut cut = ExportCut {
            instance_id: Id::new(&random_id().unwrap()).unwrap(),
            run_id: Some(random_id().unwrap()),
            view_id: Id::new(&random_id().unwrap()).unwrap(),
            published_commit: DecimalU64::new(10),
            generation: DecimalU64::new(2),
            write_lineage: None,
        };
        for (left, right) in [
            (
                SourceLineage::Released {
                    authority_epoch: Id::new(&random_id().unwrap()).unwrap(),
                },
                SourceLineage::Released {
                    authority_epoch: Id::new(&random_id().unwrap()).unwrap(),
                },
            ),
            (
                SourceLineage::Guarded {
                    backup_index_sha256: "a".repeat(64),
                },
                SourceLineage::Guarded {
                    backup_index_sha256: "b".repeat(64),
                },
            ),
        ] {
            cut.write_lineage = Some(left);
            write_rows(&before, cut.clone(), &columns, &rows);
            let mut later = cut.clone();
            later.write_lineage = Some(right);
            later.published_commit = DecimalU64::new(11);
            write_rows(&after, later, &columns, &rows);
            for format in [ComparisonFormat::Ndjson, ComparisonFormat::Csv] {
                assert_eq!(
                    compare(&before, &after, &denied, format, None)
                        .unwrap_err()
                        .code,
                    "COMPARE_LINEAGE_MISMATCH"
                );
                assert!(!denied.exists());
            }
        }
    }

    #[test]
    fn comparison_merges_exact_multiplicities_and_validates_both_pairs_before_publication() {
        let root = Scratch(std::env::temp_dir().join(random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let before = root.0.join("before");
        let after = root.0.join("after");
        let output = root.0.join("changes");
        let cut = ExportCut {
            instance_id: Id::new(&random_id().unwrap()).unwrap(),
            run_id: None,
            view_id: Id::new(&random_id().unwrap()).unwrap(),
            published_commit: DecimalU64::new(10),
            generation: DecimalU64::new(2),
            write_lineage: None,
        };
        let mut later = cut.clone();
        later.published_commit = DecimalU64::new(11);
        later.run_id = Some(random_id().unwrap());
        let columns = [
            Column {
                name: Identifier::new("note", false).unwrap(),
                data_type: DataType::Text,
                nullable: true,
            },
            Column {
                name: Identifier::new("total", false).unwrap(),
                data_type: DataType::Int128,
                nullable: false,
            },
        ];
        let huge = 9_007_199_254_740_993_i128;
        let left = [(None, 2), (Some("gone"), 1), (Some("same"), 1)];
        let right = [(None, 4), (Some("new"), huge), (Some("same"), 1)];
        write_pair(&before, cut.clone(), &columns, &left);
        write_pair(&after, later.clone(), &columns, &right);
        let report = compare(&before, &after, &output, ComparisonFormat::Ndjson, None).unwrap();
        assert_eq!(report["added_rows"], "1");
        assert_eq!(report["removed_rows"], "1");
        assert_eq!(report["changed_multiplicities"], "1");
        let diff = fs::read_to_string(&output).unwrap();
        let records: Vec<Json> = diff
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records[0]["columns"], json!(columns));
        assert_eq!(records[0]["before_commit"], "10");
        assert_eq!(records[0]["after_commit"], "11");
        for (row, (note, before, after)) in records[1..].iter().zip([
            (None, "2", "4".to_owned()),
            (Some("gone"), "1", "0".to_owned()),
            (Some("new"), "0", huge.to_string()),
        ]) {
            assert_eq!(row["values"][0]["value"], json!(note));
            assert_eq!(row["values"][1]["value"], i128::MAX.to_string());
            assert_eq!(row["before"], before);
            assert_eq!(row["after"], after);
        }
        assert_eq!(records.len(), 4);
        assert_eq!(
            fs::metadata(&output).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(compare(&before, &after, &output, ComparisonFormat::Ndjson, None).is_err());
        assert_eq!(fs::read_to_string(&output).unwrap(), diff);

        let equal = root.0.join("equal");
        let report = compare(&before, &before, &equal, ComparisonFormat::Ndjson, None).unwrap();
        assert_eq!(report["added_rows"], "0");
        assert_eq!(fs::read_to_string(equal).unwrap().lines().count(), 1);
        let denied = root.0.join("denied");
        assert_eq!(
            compare(&after, &before, &denied, ComparisonFormat::Ndjson, None)
                .unwrap_err()
                .code,
            "COMPARE_CUT_MISMATCH"
        );
        assert!(!denied.exists());
        assert_eq!(
            compare(&after, &before, &denied, ComparisonFormat::Csv, None)
                .unwrap_err()
                .code,
            "COMPARE_CUT_MISMATCH"
        );
        assert!(!denied.exists());
        write_pair(&after, cut, &columns, &right);
        assert_eq!(
            compare(&before, &after, &denied, ComparisonFormat::Ndjson, None)
                .unwrap_err()
                .code,
            "COMPARE_CUT_MISMATCH"
        );
        assert!(!denied.exists());
        let mut wrong_schema = columns.clone();
        wrong_schema[1].name = Identifier::new("different", false).unwrap();
        write_pair(&after, later.clone(), &wrong_schema, &right);
        assert_eq!(
            compare(&before, &after, &denied, ComparisonFormat::Ndjson, None)
                .unwrap_err()
                .code,
            "COMPARE_CUT_MISMATCH"
        );
        assert!(!denied.exists());

        let mut replaced_view = later.clone();
        replaced_view.generation = DecimalU64::new(3);
        write_pair(&after, replaced_view, &columns, &right);
        assert_eq!(
            compare(&before, &after, &denied, ComparisonFormat::Ndjson, None)
                .unwrap_err()
                .code,
            "COMPARE_CUT_MISMATCH"
        );
        assert!(!denied.exists());

        write_pair(&after, later, &columns, &right);
        let corrupt = fs::read_to_string(&after)
            .unwrap()
            .replace(r#""value":"new""#, r#""value":"oxx""#);
        fs::write(&after, corrupt).unwrap();
        assert!(compare(&before, &after, &denied, ComparisonFormat::Ndjson, None).is_err());
        assert!(compare(&before, &after, &denied, ComparisonFormat::Csv, None).is_err());
        assert!(!denied.exists());
    }

    #[test]
    fn keyed_comparison_validates_both_inputs_even_when_the_change_set_is_empty() {
        let root = Scratch(std::env::temp_dir().join(random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let before = root.0.join("before");
        let after = root.0.join("after");
        let output = root.0.join("changes");
        let old_cut = ExportCut {
            instance_id: Id::new(&random_id().unwrap()).unwrap(),
            run_id: None,
            view_id: Id::new(&random_id().unwrap()).unwrap(),
            generation: DecimalU64::new(1),
            published_commit: DecimalU64::new(4),
            write_lineage: None,
        };
        let new_cut = ExportCut {
            published_commit: DecimalU64::new(5),
            ..old_cut.clone()
        };
        let columns = [
            Column {
                name: Identifier::new("key", false).unwrap(),
                data_type: DataType::Text,
                nullable: false,
            },
            Column {
                name: Identifier::new("amount", false).unwrap(),
                data_type: DataType::Int128,
                nullable: false,
            },
        ];
        let rows = |key: &str, amounts: &[i128], multiplicity| {
            amounts
                .iter()
                .map(|&amount| {
                    (
                        [
                            Value::Text(Some(key.to_owned())),
                            Value::Int128(Some(amount)),
                        ],
                        multiplicity,
                    )
                })
                .collect::<Vec<_>>()
        };
        let valid = [
            rows("", &[1], 1),
            rows("\u{e000}", &[2], 1),
            rows("\u{10000}", &[3], 1),
        ]
        .concat();
        let duplicate = [valid.clone(), rows("\u{10000}", &[4], 1)].concat();
        let weighted = [valid.clone(), rows("\u{10001}", &[5], 2)].concat();
        let compare_pair = |change| {
            compare(
                &before,
                &after,
                &output,
                ComparisonFormat::Csv,
                Some(KeyedComparison {
                    name: "key",
                    change,
                }),
            )
        };

        for (left, right, right_cut) in [
            (&duplicate, &valid, &new_cut),
            (&valid, &duplicate, &new_cut),
            (&duplicate, &duplicate, &old_cut),
            (&weighted, &valid, &new_cut),
            (&valid, &weighted, &new_cut),
            (&weighted, &weighted, &old_cut),
        ] {
            write_rows(&before, old_cut.clone(), &columns, left);
            write_rows(&after, right_cut.clone(), &columns, right);
            for filter in [None, Some(ComparisonChange::Updated)] {
                assert_eq!(compare_pair(filter).unwrap_err().code, "COMPARE_KEY_ROWS");
                assert!(!output.exists());
            }
        }

        let changed = [
            rows("", &[1], 1),
            rows("\u{e000}", &[22], 1),
            rows("\u{10000}", &[3], 1),
        ]
        .concat();
        write_rows(&before, old_cut.clone(), &columns, &valid);
        write_rows(&after, old_cut.clone(), &columns, &changed);
        assert_eq!(
            compare_pair(Some(ComparisonChange::Added))
                .unwrap_err()
                .code,
            "COMPARE_CUT_MISMATCH"
        );
        assert!(!output.exists());

        write_rows(&after, new_cut.clone(), &columns, &changed);
        let corrupt = fs::read_to_string(&after)
            .unwrap()
            .replace(r#""22""#, r#""29""#);
        fs::write(&after, corrupt).unwrap();
        assert_eq!(
            compare_pair(Some(ComparisonChange::Added))
                .unwrap_err()
                .code,
            "EXPORT_INCOMPLETE"
        );
        assert!(!output.exists());

        let nullable = [
            Column {
                nullable: true,
                ..columns[0].clone()
            },
            columns[1].clone(),
        ];
        write_rows(&before, old_cut.clone(), &nullable, &valid);
        write_rows(&after, old_cut.clone(), &nullable, &valid);
        assert_eq!(compare_pair(None).unwrap_err().code, "COMPARE_KEY_SCHEMA");
        assert!(!output.exists());

        let amount_column = std::slice::from_ref(&columns[1]);
        write_rows(
            &before,
            old_cut.clone(),
            amount_column,
            &[([Value::Int128(Some(1))], 1)],
        );
        write_rows(
            &after,
            old_cut.clone(),
            amount_column,
            &[([Value::Int128(Some(1))], 1)],
        );
        assert_eq!(
            compare(
                &before,
                &after,
                &output,
                ComparisonFormat::Ndjson,
                Some(KeyedComparison {
                    name: "amount",
                    change: None
                })
            )
            .unwrap_err()
            .code,
            "COMPARE_KEY_SCHEMA"
        );
        assert!(!output.exists());

        let key_column = std::slice::from_ref(&columns[0]);
        let key_only = [([Value::Text(Some(String::new()))], 1)];
        write_rows(&before, old_cut.clone(), key_column, &key_only);
        write_rows(&after, old_cut.clone(), key_column, &key_only);
        assert_eq!(compare_pair(None).unwrap()["updated_rows"], "0");
        assert_eq!(fs::read_to_string(&output).unwrap(), "change,key.key\r\n");
        fs::remove_file(&output).unwrap();

        write_rows(&before, old_cut, &columns, &valid);
        write_rows(&after, new_cut, &columns, &changed);
        let filtered = compare_pair(Some(ComparisonChange::Removed)).unwrap();
        assert_eq!(filtered["selected_rows"], "0");
        assert_eq!(filtered["updated_rows"], "1");
        assert_eq!(
            fs::read_to_string(&output).unwrap(),
            "change,key.key,before.amount,after.amount\r\n"
        );
        fs::remove_file(&output).unwrap();
        assert_eq!(compare_pair(None).unwrap()["updated_rows"], "1");
        assert_eq!(
            fs::read_to_string(&output).unwrap(),
            "change,key.key,before.amount,after.amount\r\nupdated,\u{e000},2,22\r\n"
        );
        assert_eq!(
            fs::metadata(&output).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(fs::read_dir(&root.0).unwrap().count(), 5);
    }

    #[test]
    fn csv_changes_preserve_text_decimals_and_exact_counts_with_unique_headers() {
        let mut output = Output {
            writer: Vec::new(),
            remaining: 4096,
            exceeded: false,
            format: ComparisonFormat::Csv,
        };
        let id = Id::new(&random_id().unwrap()).unwrap();
        let decimal = DecimalType::new(38, 6).unwrap();
        let price = "99999999999999999999999999999999.123456";
        let columns = [
            ("rowvane_before_multiplicity", DataType::Text, true),
            (
                "rowvane_after_multiplicity",
                DataType::Decimal(decimal),
                false,
            ),
        ]
        .map(|(name, data_type, nullable)| Column {
            name: Identifier::new(name, false).unwrap(),
            data_type,
            nullable,
        });
        let names = output
            .header(Header {
                kind: "header",
                format: FORMAT,
                instance_id: &id,
                view_id: &id,
                generation: DecimalU64::new(1),
                before_commit: DecimalU64::new(2),
                after_commit: DecimalU64::new(3),
                write_lineage: None,
                columns: &columns,
                primary_key: None,
                change: None,
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            names,
            [
                "rowvane_before_multiplicity_",
                "rowvane_after_multiplicity_"
            ]
        );
        let huge = i128::MAX.to_string();
        for (text, before, after) in [
            (None, "0", huge.as_str()),
            (Some("\\N,\"quoted\"\r\nsecond"), "1", "0"),
        ] {
            let values = [
                Value::Text(text.map(str::to_owned)),
                Value::parse_decimal(decimal, price).unwrap(),
            ];
            output
                .bag_change(Change {
                    kind: "change",
                    values: &values,
                    before,
                    after,
                })
                .unwrap();
        }
        assert_eq!(
            String::from_utf8(output.writer).unwrap(),
            format!(
                "rowvane_before_multiplicity,rowvane_after_multiplicity,rowvane_before_multiplicity_,rowvane_after_multiplicity_\r\n\\N,{price},0,{huge}\r\n\"\\\\N,\"\"quoted\"\"\r\nsecond\",{price},1,0\r\n"
            )
        );
    }

    #[test]
    fn comparison_writer_reports_the_output_limit() {
        let mut output = Output {
            writer: Vec::new(),
            remaining: 5,
            exceeded: false,
            format: ComparisonFormat::Ndjson,
        };
        assert_eq!(output.record("long").unwrap_err().code, "EXPORT_LIMIT");
        let mut csv = Output {
            writer: Vec::new(),
            remaining: 5,
            exceeded: false,
            format: ComparisonFormat::Csv,
        };
        assert_eq!(
            csv.bag_change(Change {
                kind: "change",
                values: &[],
                before: "12",
                after: "34"
            })
            .unwrap_err()
            .code,
            "EXPORT_LIMIT"
        );
    }
}
