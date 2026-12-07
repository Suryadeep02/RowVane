use rowvane_core::{
    Column, Error, Result, Row,
    database::SnapshotRef,
    durable::{DecimalU64, Id},
};
use serde::{Serialize, Serializer};
use std::{
    collections::BTreeMap,
    io,
    time::{Duration, Instant},
};

const MAX_HANDLES: usize = 4;
pub(crate) const MAX_PAGE_ROWS: usize = 1_000;
const IDLE: Duration = Duration::from_secs(30);
const LIFETIME: Duration = Duration::from_secs(5 * 60);
// IDs, cut, generation, offsets and the response envelope have bounded encodings.
// Reserve their bytes separately from the exact encoded schema and rows.
const ENVELOPE_BYTES: usize = 4_096;
const LEASE_OVERHEAD: u64 = 1_024;

pub(crate) struct SnapshotLeases {
    leases: BTreeMap<Id, Lease>,
    retained_bytes: u64,
    max_retained_bytes: u64,
    max_page_bytes: usize,
}

struct Lease {
    view_id: Id,
    commit: u64,
    generation: u64,
    columns: Vec<Column>,
    rows: Vec<SnapshotRow>,
    total_multiplicity: String,
    page_size: usize,
    row_byte_limit: usize,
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
struct SnapshotRow {
    values: Row,
    #[serde(serialize_with = "decimal_weight")]
    multiplicity: i128,
}

fn decimal_weight<S: Serializer>(
    weight: &i128,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&weight.to_string())
}

#[derive(Debug, Serialize)]
pub(crate) struct SnapshotPage<'a> {
    pub(crate) handle: Id,
    view_id: &'a Id,
    pub(crate) published_commit: DecimalU64,
    generation: DecimalU64,
    columns: &'a [Column],
    offset: DecimalU64,
    total_rows: DecimalU64,
    total_multiplicity: &'a str,
    rows: &'a [SnapshotRow],
    pub(crate) next_cursor: Option<Id>,
}

#[derive(Default)]
struct ByteCount(usize);

impl io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("snapshot encoding overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn wire_size(value: &(impl Serialize + ?Sized)) -> Result<usize> {
    let mut count = ByteCount::default();
    serde_json::to_writer(&mut count, value).map_err(|_| response_limit())?;
    Ok(count.0)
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
        snapshot: SnapshotRef<'_>,
        page_size: usize,
        now: Instant,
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
        let row_byte_limit = self
            .max_page_bytes
            .checked_sub(ENVELOPE_BYTES.saturating_add(wire_size(snapshot.columns)?))
            .ok_or_else(response_limit)?;
        let handle = token()?;
        if self.leases.contains_key(&handle) {
            return Err(Error::new(
                "SNAPSHOT_UNAVAILABLE",
                "could not allocate a unique snapshot identity",
            ));
        }
        let source = snapshot.result.rows();
        let mut rows = Vec::with_capacity(source.len());
        let mut total = 0_u128;
        for (row, count) in source {
            total = total.checked_add(*count as u128).ok_or_else(|| {
                Error::new("NUMERIC_OVERFLOW", "snapshot total multiplicity overflow")
            })?;
            rows.push(SnapshotRow {
                values: row.clone(),
                multiplicity: *count,
            });
        }
        let mut lease = Lease {
            view_id: Id::new(snapshot.view_id)?,
            commit: snapshot.commit,
            generation: snapshot.generation,
            columns: snapshot.columns.to_vec(),
            rows,
            total_multiplicity: total.to_string(),
            page_size,
            row_byte_limit,
            retained_bytes,
            opened: now,
            touched: now,
            next: None,
            last: None,
        };
        let end = lease.page_end(0)?;
        lease.next = lease.position(end)?;
        self.retained_bytes = admitted;
        self.leases.insert(handle.clone(), lease);
        Ok(self.leases[&handle].page_document(handle.clone(), 0, end))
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
        let end = lease.page_end(offset)?;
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
    fn page_end(&self, offset: usize) -> Result<usize> {
        let mut remaining = self.row_byte_limit;
        let mut end = offset;
        for row in self.rows[offset..].iter().take(self.page_size) {
            let bytes = wire_size(row)?.saturating_add(usize::from(end > offset));
            if bytes > remaining {
                if end == offset {
                    return Err(response_limit());
                }
                break;
            }
            remaining -= bytes;
            end += 1;
        }
        Ok(end)
    }

    fn position(&self, offset: usize) -> Result<Option<Position>> {
        if offset == self.rows.len() {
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
            view_id: &self.view_id,
            published_commit: DecimalU64::new(self.commit),
            generation: DecimalU64::new(self.generation),
            columns: &self.columns,
            offset: DecimalU64::new(offset as u64),
            total_rows: DecimalU64::new(self.rows.len() as u64),
            total_multiplicity: &self.total_multiplicity,
            rows: &self.rows[offset..end],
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
    fn paging_repeats_the_same_slice_with_null_multiplicity_and_old_generation() {
        let now = Instant::now();
        let columns = schema();
        let old = fixture(&[(None, 1), (Some(1), 3), (Some(5), 2), (Some(10), 1)]);
        let new = fixture(&[(Some(8), 1)]);
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
        let first = leases.open(pin(&old, &columns, 7, 1), 2, now).unwrap();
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
            .open(pin(&new, &columns, 8, 2), 2, now)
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
    fn byte_limit_splits_pages_and_rejects_an_unfit_row_without_advancing() {
        let now = Instant::now();
        let columns = schema();
        let short = wire_size(&SnapshotRow {
            values: vec![Value::Int64(Some(1))],
            multiplicity: 1,
        })
        .unwrap();
        let bytes = ENVELOPE_BYTES + wire_size(&columns).unwrap() + short;
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, bytes);
        let relation = fixture(&[(Some(1), 1), (Some(2), 1)]);
        let first = leases.open(pin(&relation, &columns, 4, 1), 2, now).unwrap();
        assert_eq!(first.rows.len(), 1);
        let (handle, cursor) = (first.handle, first.next_cursor.unwrap());
        let second = leases.page(&handle, &cursor, now).unwrap();
        assert_eq!(second.rows[0].values, vec![Value::Int64(Some(2))]);
        assert!(second.next_cursor.is_none());

        let relation = fixture(&[(Some(1), 1), (Some(i64::MAX), 1)]);
        let first = leases.open(pin(&relation, &columns, 4, 1), 2, now).unwrap();
        let (handle, cursor) = (first.handle, first.next_cursor.unwrap());
        for _ in 0..2 {
            assert_eq!(
                leases.page(&handle, &cursor, now).unwrap_err().code,
                "RESPONSE_LIMIT"
            );
        }
        let charged = leases.retained_bytes;
        let relation = fixture(&[(Some(i64::MAX), 1)]);
        assert_eq!(
            leases
                .open(pin(&relation, &columns, 4, 1), 2, now)
                .unwrap_err()
                .code,
            "RESPONSE_LIMIT"
        );
        assert_eq!(leases.retained_bytes, charged);
    }

    #[test]
    fn leases_enforce_quota_expire_idle_and_keep_a_fixed_maximum_lifetime() {
        let now = Instant::now();
        let columns = schema();
        let relation = fixture(&[(Some(1), 1), (Some(2), 1)]);
        let mut tiny = SnapshotLeases::new(1, 8 * 1024 * 1024);
        assert_eq!(
            tiny.open(pin(&relation, &columns, 4, 1), 1, now)
                .unwrap_err()
                .code,
            "SNAPSHOT_LEASE_LIMIT"
        );
        let mut leases = SnapshotLeases::new(64 * 1024 * 1024, 8 * 1024 * 1024);
        let first = leases.open(pin(&relation, &columns, 4, 1), 1, now).unwrap();
        let (handle, cursor) = (first.handle.clone(), first.next_cursor.clone().unwrap());
        for _ in 1..4 {
            leases.open(pin(&relation, &columns, 4, 1), 1, now).unwrap();
        }
        assert_eq!(
            leases
                .open(pin(&relation, &columns, 4, 1), 1, now)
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
            .open(pin(&relation, &columns, 4, 1), 1, made)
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
