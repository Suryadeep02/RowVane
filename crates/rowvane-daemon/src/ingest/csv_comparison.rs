use super::{
    Encoding, MAX_FILE_BYTES, MAX_MANIFEST_BYTES, MAX_TRANSACTION_BYTES, Records, read_file,
    records::invalid, snapshot_plan::reviewed_snapshot_schema,
};
use rowvane_core::{
    Error, Result, Row, Schema, Value,
    durable::{DecimalU64, MAX_SOURCE_KEYS, SourceChange, SourceMode},
};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::{mem::size_of, path::Path};

const MAX_INDEX_BYTES: usize = 32 * 1024 * 1024;
const MAX_REPORT_BYTES: usize = 256 * 1024;
const MAX_LOCATIONS: usize = 20;

struct IndexedRow {
    key: Value,
    line: usize,
    start: usize,
    len: usize,
}

impl IndexedRow {
    fn position(&self) -> Json {
        json!({
            "line":DecimalU64::new(self.line as u64),
            "byte_offset":DecimalU64::new(self.start as u64),
        })
    }
}

#[derive(Default)]
struct IndexBudget(usize);

impl IndexBudget {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.0 = self
            .0
            .checked_add(bytes)
            .filter(|used| *used <= MAX_INDEX_BYTES)
            .ok_or_else(index_limit)?;
        Ok(())
    }

    fn reserve(&mut self, index: &mut Vec<IndexedRow>) -> Result<()> {
        if index.len() == index.capacity() {
            let capacity = index.capacity();
            let extra = (MAX_SOURCE_KEYS - capacity).min(1024);
            self.charge(extra * size_of::<IndexedRow>())?;
            index.try_reserve_exact(extra).map_err(|_| index_limit())?;
            // Also account for capacity granted beyond the requested chunk.
            self.charge((index.capacity() - capacity - extra) * size_of::<IndexedRow>())?;
        }
        Ok(())
    }
}

fn index_limit() -> Error {
    Error::new(
        "SNAPSHOT_COMPARE_LIMIT",
        "typed snapshot key indexes exceed the 32 MiB scratch limit",
    )
}

fn snapshot_row(records: &Records<'_>, raw: &[u8], line: usize, start: usize) -> Result<Row> {
    let event = records
        .event(raw, SourceMode::Versioned)
        .map_err(|error| invalid(line, start, &error.message))?;
    let SourceChange::Upsert { row } = event.change else {
        return Err(invalid(line, start, "expected a snapshot row"));
    };
    Ok(row)
}

struct IndexedSnapshot<'a> {
    bytes: &'a [u8],
    records: Records<'a>,
    index: Vec<IndexedRow>,
}

impl<'a> IndexedSnapshot<'a> {
    fn new(bytes: &'a [u8], layout: Schema, budget: &mut IndexBudget) -> Result<Self> {
        let mut records = Records::new(bytes, Encoding::CsvSnapshot, layout)?;
        let mut index = Vec::new();
        while !records.done() {
            let (line, start) = (records.line, records.byte);
            if index.len() >= MAX_SOURCE_KEYS {
                return Err(invalid(
                    line,
                    start,
                    "snapshot exceeds the source key limit",
                ));
            }
            let raw = records
                .next()?
                .ok_or_else(|| invalid(line, start, "incomplete snapshot record"))?;
            if records.byte - start > MAX_TRANSACTION_BYTES {
                return Err(invalid(line, start, "transaction exceeds the byte limit"));
            }
            let mut row = snapshot_row(&records, raw, line, start)?;
            let key = row.swap_remove(records.primary_key());
            if let Value::Text(Some(text)) = &key {
                budget.charge(text.capacity())?;
            }
            budget.reserve(&mut index)?;
            index.push(IndexedRow {
                key,
                line,
                start,
                len: raw.len(),
            });
        }
        // An unstable sort needs no additional row index. The physical offset
        // resolves equal keys so duplicate errors reference the later record.
        index.sort_unstable_by(|a, b| a.key.cmp(&b.key).then(a.start.cmp(&b.start)));
        if let Some(pair) = index.windows(2).find(|pair| pair[0].key == pair[1].key) {
            return Err(invalid(
                pair[1].line,
                pair[1].start,
                "duplicate snapshot key",
            ));
        }
        Ok(Self {
            bytes,
            records,
            index,
        })
    }

    fn row(&self, entry: &IndexedRow) -> Result<Row> {
        snapshot_row(
            &self.records,
            &self.bytes[entry.start..entry.start + entry.len],
            entry.line,
            entry.start,
        )
    }
}

fn sample(
    changes: &mut Vec<Json>,
    kind: &str,
    before: Option<&IndexedRow>,
    after: Option<&IndexedRow>,
) {
    if changes.len() < MAX_LOCATIONS {
        changes.push(json!({
            "kind":kind,
            "before":before.map(IndexedRow::position),
            "after":after.map(IndexedRow::position),
        }));
    }
}

pub(crate) fn compare_csv_snapshots(
    schema_path: &Path,
    before_path: &Path,
    after_path: &Path,
) -> Result<Json> {
    let schema_bytes = read_file(schema_path, MAX_MANIFEST_BYTES)?;
    let (name, layout) = reviewed_snapshot_schema(&schema_bytes)?;
    let before_bytes = read_file(before_path, MAX_FILE_BYTES)?;
    let after_bytes = read_file(after_path, MAX_FILE_BYTES)?;
    let mut budget = IndexBudget::default();
    let before = IndexedSnapshot::new(&before_bytes, layout.clone(), &mut budget)
        .map_err(|error| Error::new(&error.code, format!("before snapshot: {}", error.message)))?;
    let after = IndexedSnapshot::new(&after_bytes, layout.clone(), &mut budget)
        .map_err(|error| Error::new(&error.code, format!("after snapshot: {}", error.message)))?;
    let (mut added, mut changed, mut absent, mut unchanged) = (0_u64, 0_u64, 0_u64, 0_u64);
    let mut counts = vec![0_u64; layout.columns().len()];
    let mut changes = Vec::new();
    let (mut left, mut right) = (0, 0);
    while left < before.index.len() || right < after.index.len() {
        match (before.index.get(left), after.index.get(right)) {
            (Some(a), Some(b)) if a.key == b.key => {
                let old = before.row(a)?;
                let new = after.row(b)?;
                if old == new {
                    unchanged += 1;
                } else {
                    changed += 1;
                    for (count, (a, b)) in counts.iter_mut().zip(old.iter().zip(&new)) {
                        *count += u64::from(a != b);
                    }
                    sample(&mut changes, "changed", Some(a), Some(b));
                }
                left += 1;
                right += 1;
            }
            (Some(a), other) if other.is_none_or(|b| a.key < b.key) => {
                absent += 1;
                sample(&mut changes, "absent", Some(a), None);
                left += 1;
            }
            (_, Some(b)) => {
                added += 1;
                sample(&mut changes, "added", None, Some(b));
                right += 1;
            }
            _ => unreachable!("at least one index has a remaining key"),
        }
    }
    let decimal = DecimalU64::new;
    let columns = layout
        .columns()
        .iter()
        .zip(counts)
        .map(|(column, count)| {
            json!({
                "name":column.name,"type":column.data_type,"nullable":column.nullable,
                "changed_rows":decimal(count),
            })
        })
        .collect::<Vec<_>>();
    let report = json!({
        "kind":"rowvane-csv-snapshot-comparison-v1","table_name":name,
        "primary_key":layout.columns()[layout.primary_key()].name,"columns":columns,
        "before_sha256":format!("{:x}", Sha256::digest(&before_bytes)),
        "before_bytes":decimal(before_bytes.len() as u64),"before_rows":decimal(before.index.len() as u64),
        "after_sha256":format!("{:x}", Sha256::digest(&after_bytes)),
        "after_bytes":decimal(after_bytes.len() as u64),"after_rows":decimal(after.index.len() as u64),
        "schema_sha256":format!("{:x}", Sha256::digest(&schema_bytes)),
        "schema_bytes":decimal(schema_bytes.len() as u64),
        "added_rows":decimal(added),"changed_rows":decimal(changed),
        "absent_rows":decimal(absent),"unchanged_rows":decimal(unchanged),"changes":changes,
        "changes_truncated":added+changed+absent > MAX_LOCATIONS as u64,
    });
    crate::json_size::wire_size(&report, MAX_REPORT_BYTES - 1).ok_or_else(|| {
        Error::new(
            "SNAPSHOT_COMPARE_LIMIT",
            "the snapshot comparison exceeds the report byte limit",
        )
    })?;
    Ok(report)
}
