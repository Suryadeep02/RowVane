use crate::{
    catalog_apply::SourceLineage,
    snapshot_export::{Completion, ExportCut, ExportEncoder, MAX_EXPORT_BYTES},
};
use rowvane_core::{
    Column, DataType, Error, Result, Row,
    bag::{BagRows, Relation},
    database::SnapshotRef,
    durable::{DecimalU64, Id},
};
use serde::{Serialize, Serializer, ser::SerializeSeq};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const MAX_HANDLES: usize = 4;
pub(crate) const MAX_PAGE_ROWS: usize = 1_000;
pub(crate) const LOOKUP_BYTES: usize = 256 * 1024;
const MAX_LOOKUP_ROWS: usize = 20;
const IDLE: Duration = Duration::from_secs(30);
const LIFETIME: Duration = Duration::from_secs(5 * 60);
const LEASE_OVERHEAD: u64 = 1_024;

pub(crate) struct SnapshotLeases {
    leases: BTreeMap<Id, Lease>,
    retained_bytes: u64,
    max_retained_bytes: u64,
    max_page_bytes: usize,
}

pub(crate) struct LeaseExport {
    handle: Id,
    encoder: ExportEncoder,
}

impl LeaseExport {
    pub(crate) fn finish(self) -> Result<Completion> {
        self.encoder.finish()
    }
}

struct Lease {
    instance_id: Id,
    run_id: String,
    view_id: Id,
    commit: u64,
    generation: u64,
    write_lineage: Option<SourceLineage>,
    columns: Vec<Column>,
    result: Relation,
    total_multiplicity: u128,
    page_size: usize,
    retained_bytes: u64,
    opened: Instant,
    touched: Instant,
    next: Option<Position>,
    last: Option<ServedPage>,
}

struct Position {
    cursor: Id,
    offset: usize,
}

struct ServedPage {
    position: Position,
    end: usize,
}

#[derive(Debug, Serialize)]
struct SnapshotRow<'a> {
    values: &'a Row,
    #[serde(serialize_with = "decimal_weight")]
    multiplicity: i128,
}

#[derive(Debug)]
struct SnapshotSlice<'a> {
    rows: &'a BagRows,
    offset: usize,
    len: usize,
}

impl SnapshotSlice<'_> {
    fn iter(&self) -> impl Iterator<Item = SnapshotRow<'_>> {
        self.rows
            .iter_from(self.offset)
            .take(self.len)
            .map(|(values, count)| SnapshotRow {
                values,
                multiplicity: *count,
            })
    }
}

impl Serialize for SnapshotSlice<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.len))?;
        for row in self.iter() {
            sequence.serialize_element(&row)?;
        }
        sequence.end()
    }
}

fn decimal_weight<S: Serializer>(
    weight: &i128,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&weight.to_string())
}

fn decimal_total<S: Serializer>(
    total: &u128,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&total.to_string())
}

#[derive(Debug, Serialize)]
pub(crate) struct SnapshotPage<'a> {
    pub(crate) handle: Id,
    instance_id: &'a Id,
    run_id: &'a str,
    view_id: &'a Id,
    pub(crate) published_commit: DecimalU64,
    generation: DecimalU64,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_lineage: Option<&'a SourceLineage>,
    columns: &'a [Column],
    offset: DecimalU64,
    total_rows: DecimalU64,
    retained_bytes: DecimalU64,
    #[serde(serialize_with = "decimal_total")]
    total_multiplicity: u128,
    rows: SnapshotSlice<'a>,
    pub(crate) next_cursor: Option<Id>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SnapshotLookup<'a> {
    handle: Id,
    instance_id: &'a Id,
    run_id: &'a str,
    view_id: &'a Id,
    published_commit: DecimalU64,
    generation: DecimalU64,
    columns: &'a [Column],
    total_rows: DecimalU64,
    #[serde(serialize_with = "decimal_total")]
    total_multiplicity: u128,
    rows: Vec<SnapshotRow<'a>>,
    truncated: bool,
}

fn wire_size(value: &(impl Serialize + ?Sized)) -> Result<usize> {
    crate::json_size::wire_size(value, usize::MAX).ok_or_else(response_limit)
}

fn response_limit() -> Error {
    Error::new(
        "RESPONSE_LIMIT",
        "snapshot page schema or a single result row exceeds the byte limit",
    )
}

fn lease_limit() -> Error {
    Error::new(
        "SNAPSHOT_LEASE_LIMIT",
        "live snapshot leases exceed the count or retained byte limit",
    )
}

fn expired() -> Error {
    Error::new(
        "SNAPSHOT_EXPIRED",
        "the snapshot lease expired or was released",
    )
}

fn token() -> Result<Id> {
    let random = crate::session::random_id().map_err(|_| {
        Error::new(
            "SNAPSHOT_UNAVAILABLE",
            "cannot generate a snapshot identity",
        )
    })?;
    Id::new(&random)
}

impl SnapshotLeases {
    pub(crate) fn new(max_retained_bytes: u64, max_page_bytes: usize) -> Self {
        Self {
            leases: BTreeMap::new(),
            retained_bytes: 0,
            max_retained_bytes,
            max_page_bytes,
        }
    }

    pub(crate) fn open(
        &mut self,
        instance_id: &Id,
        run_id: &str,
        snapshot: SnapshotRef<'_>,
        page_size: usize,
        now: Instant,
    ) -> Result<SnapshotPage<'_>> {
        self.open_with_lineage(instance_id, run_id, snapshot, page_size, now, None)
    }

    pub(crate) fn open_with_lineage(
        &mut self,
        instance_id: &Id,
        run_id: &str,
        snapshot: SnapshotRef<'_>,
        page_size: usize,
        now: Instant,
        write_lineage: Option<SourceLineage>,
    ) -> Result<SnapshotPage<'_>> {
        if !(1..=MAX_PAGE_ROWS).contains(&page_size) {
            return Err(Error::new(
                "INVALID_SNAPSHOT_PAGE_SIZE",
                "snapshot page size must be between 1 and 1000",
            ));
        }
        self.purge(now);
        let retained_bytes = snapshot
            .estimated_owned_bytes()
            .saturating_add(LEASE_OVERHEAD);
        let admitted = self
            .retained_bytes
            .checked_add(retained_bytes)
            .ok_or_else(lease_limit)?;
        if self.leases.len() == MAX_HANDLES || admitted > self.max_retained_bytes {
            return Err(lease_limit());
        }
        let handle = token()?;
        if self.leases.contains_key(&handle) {
            return Err(Error::new(
                "SNAPSHOT_UNAVAILABLE",
                "could not allocate a unique snapshot identity",
            ));
        }
        let total = snapshot.result.total_multiplicity()?;
        let mut lease = Lease {
            instance_id: instance_id.clone(),
            run_id: run_id.to_owned(),
            view_id: Id::new(snapshot.view_id)?,
            commit: snapshot.commit,
            generation: snapshot.generation,
            write_lineage,
            columns: snapshot.columns.to_vec(),
            result: snapshot.result.clone(),
            total_multiplicity: total,
            page_size,
            retained_bytes,
            opened: now,
            touched: now,
            next: None,
            last: None,
        };
        let end = lease.page_end(&handle, 0, self.max_page_bytes)?;
        lease.next = lease.position(end)?;
        self.retained_bytes = admitted;
        self.leases.insert(handle.clone(), lease);
        Ok(self.leases[&handle].page_document(handle.clone(), 0, end))
    }

    pub(crate) fn open_pair<T>(
        &mut self,
        instance_id: &Id,
        run_id: &str,
        snapshots: [SnapshotRef<'_>; 2],
        now: Instant,
        encode: impl FnOnce([SnapshotPage<'_>; 2]) -> Result<T>,
    ) -> Result<T> {
        let [first, second] = snapshots;
        let first = self.open(instance_id, run_id, first, 1, now)?.handle;
        let second = match self.open(instance_id, run_id, second, 1, now) {
            Ok(page) => page.handle,
            Err(error) => {
                self.release(&first, now)?;
                return Err(error);
            }
        };
        let initial = |handle: &Id| {
            let lease = &self.leases[handle];
            let end = lease
                .next
                .as_ref()
                .map_or(lease.result.rows().len(), |next| next.offset);
            lease.page_document(handle.clone(), 0, end)
        };
        let result = encode([initial(&first), initial(&second)]);
        if result.is_err() {
            self.release(&first, now)?;
            self.release(&second, now)?;
        }
        result
    }

    pub(crate) fn page(
        &mut self,
        handle: &Id,
        cursor: &Id,
        now: Instant,
    ) -> Result<SnapshotPage<'_>> {
        self.purge(now);
        let lease = self.leases.get_mut(handle).ok_or_else(expired)?;
        if let Some(last) = &lease.last
            && &last.position.cursor == cursor
        {
            lease.touched = now;
            return Ok(lease.page_document(handle.clone(), last.position.offset, last.end));
        }
        let offset = lease
            .next
            .as_ref()
            .filter(|next| &next.cursor == cursor)
            .map(|next| next.offset)
            .ok_or_else(|| {
                Error::new(
                    "INVALID_SNAPSHOT_CURSOR",
                    "cursor is outside the snapshot lease",
                )
            })?;
        let end = lease.page_end(handle, offset, self.max_page_bytes)?;
        let next = lease.position(end)?;
        if next.as_ref().is_some_and(|next| {
            &next.cursor == cursor
                || lease
                    .last
                    .as_ref()
                    .is_some_and(|last| next.cursor == last.position.cursor)
        }) {
            return Err(Error::new(
                "SNAPSHOT_UNAVAILABLE",
                "could not allocate a unique snapshot cursor",
            ));
        }
        lease.last = Some(ServedPage {
            position: lease.next.take().expect("checked cursor"),
            end,
        });
        lease.next = next;
        lease.touched = now;
        Ok(lease.page_document(handle.clone(), offset, end))
    }

    pub(crate) fn release(&mut self, handle: &Id, now: Instant) -> Result<()> {
        self.purge(now);
        let lease = self.leases.remove(handle).ok_or_else(expired)?;
        self.retained_bytes -= lease.retained_bytes;
        Ok(())
    }

    pub(crate) fn lookup<'a>(
        &'a mut self,
        handle: &Id,
        prefix: &'a Row,
        now: Instant,
    ) -> Result<SnapshotLookup<'a>> {
        self.purge(now);
        let lease = self.leases.get_mut(handle).ok_or_else(expired)?;
        if prefix.len() != 1
            || prefix[0].is_null()
            || !matches!(prefix[0].data_type(), DataType::Int64 | DataType::Text)
            || !lease
                .columns
                .first()
                .is_some_and(|column| column.data_type == prefix[0].data_type())
        {
            return Err(Error::new(
                "SNAPSHOT_LOOKUP_KEY",
                "use a non-null leading INT64 or TEXT value",
            ));
        }
        prefix[0].validate()?;
        let mut document = SnapshotLookup {
            handle: handle.clone(),
            instance_id: &lease.instance_id,
            run_id: &lease.run_id,
            view_id: &lease.view_id,
            published_commit: DecimalU64::new(lease.commit),
            generation: DecimalU64::new(lease.generation),
            columns: &lease.columns,
            total_rows: DecimalU64::new(lease.result.rows().len() as u64),
            total_multiplicity: lease.total_multiplicity,
            rows: Vec::new(),
            truncated: false,
        };
        let limit = self.max_page_bytes.min(LOOKUP_BYTES);
        let mut remaining =
            limit - crate::json_size::wire_size(&document, limit).ok_or_else(response_limit)?;
        for (values, weight) in lease.result.rows().with_prefix(prefix) {
            if document.rows.len() == MAX_LOOKUP_ROWS {
                document.truncated = true;
                break;
            }
            let row = SnapshotRow {
                values,
                multiplicity: *weight,
            };
            let separator = usize::from(!document.rows.is_empty());
            let fit = remaining
                .checked_sub(separator)
                .and_then(|bytes| crate::json_size::wire_size(&row, bytes));
            let Some(bytes) = fit else {
                if document.rows.is_empty() {
                    return Err(response_limit());
                }
                document.truncated = true;
                break;
            };
            remaining -= bytes + separator;
            document.rows.push(row);
        }
        lease.touched = now;
        Ok(document)
    }

    pub(crate) fn start_export(
        &mut self,
        handle: &Id,
        now: Instant,
    ) -> Result<(LeaseExport, Vec<u8>)> {
        self.purge(now);
        let lease = self.leases.get_mut(handle).ok_or_else(expired)?;
        let cut = ExportCut {
            instance_id: lease.instance_id.clone(),
            run_id: Some(lease.run_id.clone()),
            view_id: lease.view_id.clone(),
            published_commit: DecimalU64::new(lease.commit),
            generation: DecimalU64::new(lease.generation),
            write_lineage: lease.write_lineage.clone(),
        };
        let (encoder, header) = ExportEncoder::start(
            cut,
            &lease.columns,
            lease.result.rows().len(),
            lease.total_multiplicity,
            MAX_EXPORT_BYTES,
        )?;
        lease.touched = now;
        Ok((
            LeaseExport {
                handle: handle.clone(),
                encoder,
            },
            header,
        ))
    }

    pub(crate) fn export_chunk(
        &mut self,
        export: &mut LeaseExport,
        now: Instant,
    ) -> Result<Vec<u8>> {
        self.purge(now);
        let lease = self.leases.get_mut(&export.handle).ok_or_else(expired)?;
        let mut chunk = Vec::new();
        for (row, weight) in lease
            .result
            .rows()
            .iter_from(export.encoder.written_rows())
            .take(MAX_PAGE_ROWS)
        {
            export.encoder.write_row(&mut chunk, row, *weight)?;
            if chunk.len() >= 256 * 1024 {
                break;
            }
        }
        lease.touched = now;
        Ok(chunk)
    }

    pub(crate) fn purge(&mut self, now: Instant) {
        self.leases.retain(|_, lease| {
            let live = now.saturating_duration_since(lease.touched) < IDLE
                && now.saturating_duration_since(lease.opened) < LIFETIME;
            if !live {
                self.retained_bytes -= lease.retained_bytes;
            }
            live
        });
    }
}

impl Lease {
    fn page_end(&self, handle: &Id, offset: usize, max_page_bytes: usize) -> Result<usize> {
        let mut envelope = self.page_document(handle.clone(), offset, offset);
        envelope.next_cursor = None;
        let mut remaining = max_page_bytes
            .checked_sub(wire_size(&envelope)?)
            .ok_or_else(response_limit)?;
        let cursor_bytes = wire_size(handle)? - b"null".len();
        let mut end = offset;
        let mut fit = offset;
        for (values, weight) in self.result.rows().iter_from(offset).take(self.page_size) {
            let row = SnapshotRow {
                values,
                multiplicity: *weight,
            };
            let bytes = wire_size(&row)?.saturating_add(usize::from(end > offset));
            if bytes > remaining {
                break;
            }
            remaining -= bytes;
            end += 1;
            if end == self.result.rows().len() || remaining >= cursor_bytes {
                fit = end;
            }
        }
        if fit == offset && offset != self.result.rows().len() {
            return Err(response_limit());
        }
        Ok(fit)
    }

    fn position(&self, offset: usize) -> Result<Option<Position>> {
        if offset == self.result.rows().len() {
            return Ok(None);
        }
        Ok(Some(Position {
            cursor: token()?,
            offset,
        }))
    }

    fn page_document(&self, handle: Id, offset: usize, end: usize) -> SnapshotPage<'_> {
        SnapshotPage {
            handle,
            instance_id: &self.instance_id,
            run_id: &self.run_id,
            view_id: &self.view_id,
            published_commit: DecimalU64::new(self.commit),
            generation: DecimalU64::new(self.generation),
            write_lineage: self.write_lineage.as_ref(),
            columns: &self.columns,
            offset: DecimalU64::new(offset as u64),
            total_rows: DecimalU64::new(self.result.rows().len() as u64),
            retained_bytes: DecimalU64::new(self.retained_bytes),
            total_multiplicity: self.total_multiplicity,
            rows: SnapshotSlice {
                rows: self.result.rows(),
                offset,
                len: end - offset,
            },
            next_cursor: self.next.as_ref().map(|next| next.cursor.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rowvane_core::{
        Column, DataType, Identifier, Value,
        bag::{Delta, Relation},
    };

    const INSTANCE: &str = "11111111-1111-4111-8111-111111111111";
    const RUN: &str = "22222222-2222-4222-8222-222222222222";
    const VIEW: &str = "33333333-3333-4333-8333-333333333333";

    fn fixture(rows: &[(Option<i64>, i128)]) -> Relation {
        let mut delta = Delta::default();
        for &(value, count) in rows {
            delta.add(vec![Value::Int64(value)], count).unwrap();
        }
        Relation::default().apply(&delta).unwrap()
    }

    fn pin<'a>(
        relation: &'a Relation,
        columns: &'a [Column],
        cut: u64,
        generation: u64,
    ) -> SnapshotRef<'a> {
        SnapshotRef {
            view_id: VIEW,
            generation,
            commit: cut,
            columns,
            result: relation,
        }
    }

    fn schema() -> [Column; 1] {
        [Column {
            name: Identifier::new("amount", false).unwrap(),
            data_type: DataType::Int64,
            nullable: true,
        }]
    }

    #[test]
    fn a_paged_lease_borrows_the_original_row_values() {
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
        let initial = fixture(&[(Some(1), 1), (Some(2), 3)]);
        let original = initial.rows().keys().next().unwrap();
        let columns = schema();
        let page = leases
            .open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&initial, &columns, 4, 1),
                1,
                Instant::now(),
            )
            .unwrap();
        assert_eq!(
            page.rows.iter().next().unwrap().values.as_ptr(),
            original.as_ptr()
        );
    }

    #[test]
    fn paging_repeats_the_same_slice_with_null_multiplicity_and_old_generation() {
        let now = Instant::now();
        let columns = schema();
        let old = fixture(&[(None, 1), (Some(1), 3), (Some(5), 2), (Some(10), 1)]);
        let new = fixture(&[(Some(8), 1)]);
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
        let first = leases
            .open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&old, &columns, 7, 1),
                2,
                now,
            )
            .unwrap();
        let first_wire = serde_json::to_value(&first).unwrap();
        let (handle, cursor) = (first.handle.clone(), first.next_cursor.clone().unwrap());
        assert_eq!(
            first_wire["rows"],
            serde_json::json!([
                {"values":[{"type":"int64","value":null}],"multiplicity":"1"},
                {"values":[{"type":"int64","value":"1"}],"multiplicity":"3"},
            ])
        );
        let after = leases
            .open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&new, &columns, 8, 2),
                2,
                now,
            )
            .unwrap()
            .handle
            .clone();
        assert_eq!(
            leases.page(&after, &cursor, now).unwrap_err().code,
            "INVALID_SNAPSHOT_CURSOR"
        );
        let last = leases.page(&handle, &cursor, now).unwrap();
        let actual = serde_json::to_value(&last).unwrap();
        assert_eq!(actual["published_commit"], "7");
        assert_eq!(actual["generation"], "1");
        assert_eq!(actual["offset"], "2");
        assert_eq!(actual["total_multiplicity"], "7");
        assert_eq!(actual["next_cursor"], serde_json::Value::Null);
        assert_eq!(
            actual["rows"],
            serde_json::json!([
                {"values":[{"type":"int64","value":"5"}],"multiplicity":"2"},
                {"values":[{"type":"int64","value":"10"}],"multiplicity":"1"},
            ])
        );
        assert_eq!(
            serde_json::to_value(leases.page(&handle, &cursor, now).unwrap()).unwrap(),
            actual
        );
        leases.release(&handle, now).unwrap();
        assert_eq!(
            leases.page(&handle, &cursor, now).unwrap_err().code,
            "SNAPSHOT_EXPIRED"
        );
    }

    #[test]
    fn lookup_seeks_exact_text_prefixes_and_caps_results_without_advancing_cursor() {
        let now = Instant::now();
        let instance = Id::new(INSTANCE).unwrap();
        let columns = [
            Column {
                name: Identifier::new("category", false).unwrap(),
                data_type: DataType::Text,
                nullable: true,
            },
            Column {
                name: Identifier::new("amount", false).unwrap(),
                data_type: DataType::Int64,
                nullable: true,
            },
        ];
        let mut delta = Delta::default();
        delta
            .add(vec![Value::Text(None), Value::Int64(None)], 1)
            .unwrap();
        for index in 0..1_000 {
            delta
                .add(
                    vec![
                        Value::Text(Some(format!("A{index:04}"))),
                        Value::Int64(Some(index)),
                    ],
                    1,
                )
                .unwrap();
        }
        let key = Value::Text(Some("B\n".to_owned()));
        for index in 0..21 {
            delta
                .add(vec![key.clone(), Value::Int64(Some(index))], 3)
                .unwrap();
        }
        delta
            .add(
                vec![Value::Text(Some("B\nextra".to_owned())), Value::Int64(None)],
                9,
            )
            .unwrap();
        let relation = Relation::default().apply(&delta).unwrap();
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, crate::api::LARGE_REPLY_BYTES);
        let page = leases
            .open(&instance, RUN, pin(&relation, &columns, 7, 2), 2, now)
            .unwrap();
        let (handle, cursor) = (page.handle, page.next_cursor.unwrap());
        let prefix = vec![key.clone()];
        let lookup = leases.lookup(&handle, &prefix, now).unwrap();
        assert!(lookup.truncated);
        assert_eq!(lookup.rows.len(), MAX_LOOKUP_ROWS);
        for (i, row) in lookup.rows.iter().enumerate() {
            assert_eq!(row.values, &vec![key.clone(), Value::Int64(Some(i as i64))]);
            assert_eq!(row.multiplicity, 3);
        }
        let page = leases.page(&handle, &cursor, now).unwrap();
        assert_eq!(page.offset.get(), 2);
        assert_eq!(
            page.rows.iter().next().unwrap().values[0],
            Value::Text(Some("A0001".to_owned()))
        );
        let adjacent = vec![Value::Text(Some("B\nextra".to_owned()))];
        let exact = leases.lookup(&handle, &adjacent, now).unwrap();
        assert_eq!(exact.rows.len(), 1);
        assert!(!exact.truncated);
        assert_eq!(exact.rows[0].multiplicity, 9);
        let absent = vec![Value::Text(Some("B".to_owned()))];
        assert!(
            leases
                .lookup(&handle, &absent, now)
                .unwrap()
                .rows
                .is_empty()
        );
        assert_eq!(
            leases
                .lookup(&handle, &prefix, now + IDLE)
                .unwrap_err()
                .code,
            "SNAPSHOT_EXPIRED"
        );
    }

    #[test]
    fn lookup_limits_encoded_bytes_even_when_the_lease_can_page_a_wider_result() {
        let now = Instant::now();
        let columns = [
            schema()[0].clone(),
            Column {
                name: Identifier::new("detail", false).unwrap(),
                data_type: DataType::Text,
                nullable: false,
            },
        ];
        let mut delta = Delta::default();
        let key = Value::Int64(Some(i64::MAX));
        for i in 0..3 {
            let detail = format!("{i}{}", "\u{1}".repeat(16_000));
            delta
                .add(vec![key.clone(), Value::Text(Some(detail))], 1)
                .unwrap();
        }
        let relation = Relation::default().apply(&delta).unwrap();
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, crate::api::LARGE_REPLY_BYTES);
        let handle = leases
            .open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&relation, &columns, 7, 2),
                1,
                now,
            )
            .unwrap()
            .handle;
        let prefix = vec![key];
        let lookup = leases.lookup(&handle, &prefix, now).unwrap();
        assert!(lookup.truncated);
        assert_eq!(lookup.rows.len(), 2);
        assert!(wire_size(&lookup).unwrap() <= LOOKUP_BYTES);
    }

    #[test]
    fn byte_limit_splits_pages_and_rejects_an_unfit_row_without_advancing() {
        let now = Instant::now();
        let columns = schema();
        let instance = Id::new(INSTANCE).unwrap();
        let wire_limit = |relation: &Relation| {
            let mut broad = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
            let first = broad
                .open(&instance, RUN, pin(relation, &columns, 4, 1), 1, now)
                .unwrap();
            wire_size(&first).unwrap()
        };
        let relation = fixture(&[(Some(1), 1), (Some(2), 1)]);
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, wire_limit(&relation));
        let first = leases
            .open(&instance, RUN, pin(&relation, &columns, 4, 1), 2, now)
            .unwrap();
        assert_eq!(first.rows.len, 1);
        let (handle, cursor) = (first.handle, first.next_cursor.unwrap());
        let second = leases.page(&handle, &cursor, now).unwrap();
        assert_eq!(
            second.rows.iter().next().unwrap().values,
            &vec![Value::Int64(Some(2))]
        );
        assert!(second.next_cursor.is_none());

        let relation = fixture(&[(Some(1), 1), (Some(i64::MAX), i128::MAX)]);
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, wire_limit(&relation));
        let first = leases
            .open(&instance, RUN, pin(&relation, &columns, 4, 1), 2, now)
            .unwrap();
        let (handle, cursor) = (first.handle, first.next_cursor.unwrap());
        for _ in 0..2 {
            assert_eq!(
                leases.page(&handle, &cursor, now).unwrap_err().code,
                "RESPONSE_LIMIT"
            );
        }
        assert_eq!(leases.leases[&handle].next.as_ref().unwrap().cursor, cursor);
    }

    #[test]
    fn a_complete_page_uses_the_actual_encoded_byte_limit() {
        let now = Instant::now();
        let instance = Id::new(INSTANCE).unwrap();
        let columns = (0..86)
            .map(|i| Column {
                name: Identifier::new(&format!("value_{i}"), false).unwrap(),
                data_type: DataType::Text,
                nullable: false,
            })
            .collect::<Vec<_>>();
        let relation = |tail: String| {
            let mut values =
                vec![Value::Text(Some("\u{1}".repeat(rowvane_core::types::MAX_TEXT_BYTES))); 85];
            let tail = Value::Text(Some(tail));
            tail.validate().unwrap();
            values.push(tail);
            let mut delta = Delta::default();
            delta.add(values, 1).unwrap();
            Relation::default().apply(&delta).unwrap()
        };
        let max = crate::api::LARGE_REPLY_BYTES;
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, max);
        let initial = relation(String::new());
        let prefix = leases
            .open(&instance, RUN, pin(&initial, &columns, 4, 1), 1, now)
            .unwrap();
        let remainder = max - wire_size(&prefix).unwrap();
        let tail = "\u{1}".repeat(remainder / 6) + &"a".repeat(remainder % 6);
        let matched = relation(tail.clone());
        let page = leases
            .open(&instance, RUN, pin(&matched, &columns, 4, 1), 1, now)
            .unwrap();
        assert_eq!(wire_size(&page).unwrap(), max);
        let oversized = relation(tail + "a");
        let charged = leases.retained_bytes;
        assert_eq!(
            leases
                .open(&instance, RUN, pin(&oversized, &columns, 4, 1), 1, now)
                .unwrap_err()
                .code,
            "RESPONSE_LIMIT"
        );
        assert_eq!(leases.retained_bytes, charged);
    }

    #[test]
    fn a_lease_expiring_between_export_chunks_cannot_complete() {
        let now = Instant::now();
        let columns = schema();
        let rows = (0..1_001).map(|key| (Some(key), 1)).collect::<Vec<_>>();
        let relation = fixture(&rows);
        let instance = Id::new(INSTANCE).unwrap();
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
        let handle = leases
            .open(&instance, RUN, pin(&relation, &columns, 4, 1), 2, now)
            .unwrap()
            .handle;
        let (mut export, _) = leases.start_export(&handle, now).unwrap();
        assert_eq!(
            leases
                .export_chunk(&mut export, now)
                .unwrap()
                .iter()
                .filter(|byte| **byte == b'\n')
                .count(),
            1_000
        );
        assert_eq!(
            leases
                .export_chunk(&mut export, now + IDLE)
                .unwrap_err()
                .code,
            "SNAPSHOT_EXPIRED"
        );
        assert_eq!(export.finish().unwrap_err().code, "EXPORT_INCOMPLETE");
    }

    #[test]
    fn leases_enforce_quota_expire_idle_and_keep_a_fixed_maximum_lifetime() {
        let now = Instant::now();
        let columns = schema();
        let relation = fixture(&[(Some(1), 1), (Some(2), 1)]);
        let mut tiny = SnapshotLeases::new(1, 8 * 1024 * 1024);
        assert_eq!(
            tiny.open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&relation, &columns, 4, 1),
                1,
                now
            )
            .unwrap_err()
            .code,
            "SNAPSHOT_LEASE_LIMIT"
        );
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
        let first = leases
            .open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&relation, &columns, 4, 1),
                1,
                now,
            )
            .unwrap();
        let (handle, cursor) = (first.handle.clone(), first.next_cursor.clone().unwrap());
        for _ in 1..4 {
            leases
                .open(
                    &Id::new(INSTANCE).unwrap(),
                    RUN,
                    pin(&relation, &columns, 4, 1),
                    1,
                    now,
                )
                .unwrap();
        }
        assert_eq!(
            leases
                .open(
                    &Id::new(INSTANCE).unwrap(),
                    RUN,
                    pin(&relation, &columns, 4, 1),
                    1,
                    now
                )
                .unwrap_err()
                .code,
            "SNAPSHOT_LEASE_LIMIT"
        );
        for seconds in (29..300).step_by(29) {
            leases
                .page(&handle, &cursor, now + Duration::from_secs(seconds))
                .unwrap();
        }
        assert_eq!(
            leases
                .page(&handle, &cursor, now + Duration::from_secs(300))
                .unwrap_err()
                .code,
            "SNAPSHOT_EXPIRED"
        );
        let made = now + Duration::from_secs(301);
        let idle = leases
            .open(
                &Id::new(INSTANCE).unwrap(),
                RUN,
                pin(&relation, &columns, 4, 1),
                1,
                made,
            )
            .unwrap();
        let (handle, cursor) = (idle.handle.clone(), idle.next_cursor.clone().unwrap());
        assert_eq!(
            leases
                .page(&handle, &cursor, made + Duration::from_secs(30))
                .unwrap_err()
                .code,
            "SNAPSHOT_EXPIRED"
        );
    }
}
