use super::path::BackupPath;
use super::*;
use crate::{canonical, durable::DecimalU64};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};
const CAP: usize = 65536;
const CONTROL: u64 = 16384;
fn corrupt() -> Error {
    Error::new(
        "CORRUPT_BACKUP",
        "backup envelope, ordering, schema or checksum is invalid",
    )
}
fn io_error() -> Error {
    Error::new(
        "BACKUP_IO",
        "backup index read/write failed; preserve partial evidence",
    )
}
fn exact(r: &mut impl Read, b: &mut [u8]) -> Result<()> {
    r.read_exact(b).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            corrupt()
        } else {
            io_error()
        }
    })
}
fn eof(r: &mut impl Read) -> Result<()> {
    let mut b = [0];
    loop {
        match r.read(&mut b) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(corrupt()),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(io_error()),
        }
    }
}
fn hash_ok(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn uuid(id: &Id) -> [u8; 16] {
    u128::from_str_radix(&id.as_str().replace('-', ""), 16)
        .expect("validated ID")
        .to_be_bytes()
}
fn json_error(e: Error) -> Error {
    if matches!(
        e.code.as_str(),
        "MEMORY_LIMIT" | "FRAME_LIMIT" | "RECOVERY_RESOURCE_INCOMPATIBLE"
    ) {
        resource()
    } else {
        corrupt()
    }
}
fn available(limits: &BackupLimits, held: u64) -> Result<u64> {
    limits
        .max_staged_bytes
        .checked_sub(CONTROL.saturating_add(held))
        .ok_or_else(resource)
}
fn payload<T: Serialize + ?Sized>(v: &T, limits: &BackupLimits, held: u64) -> Result<Vec<u8>> {
    let memory = available(limits, held)?;
    canonical::metrics::serialized(v, CAP, memory).map_err(json_error)?;
    let value = serde_json::to_value(v).map_err(|_| corrupt())?;
    canonical::encode_journal(&value).map_err(json_error)
}
fn parse(p: &[u8], limits: &BackupLimits, held: u64) -> Result<serde_json::Value> {
    canonical::metrics::input(p, available(limits, held.saturating_add(p.len() as u64))?)
        .map_err(json_error)?;
    let v = canonical::parse_journal(std::str::from_utf8(p).map_err(|_| corrupt())?)
        .map_err(json_error)?;
    if canonical::encode_journal(&v).map_err(json_error)? != p {
        return Err(corrupt());
    }
    Ok(v)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BackupComplete {
    pub report: BackupReport,
    pub index_bytes: u64,
    pub authentication: Option<crate::privacy::KeyProof>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompleteWire {
    kind: String,
    format_version: String,
    semantic_version: String,
    instance_id: Id,
    commit: DecimalU64,
    index_bytes: DecimalU64,
    index_sha256: String,
    file_count: DecimalU64,
    directory_count: DecimalU64,
    total_file_bytes: DecimalU64,
    logical_sha256: String,
    derived_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    authentication: Option<crate::privacy::KeyProof>,
}
impl BackupComplete {
    pub(super) fn sign(
        &mut self,
        key: &crate::privacy::WorkspaceKey,
        limits: &BackupLimits,
    ) -> Result<()> {
        self.authentication =
            Some(key.prove_backup(uuid(&self.report.instance_id), self.binding(limits)?)?);
        Ok(())
    }

    pub(super) fn verify(
        &self,
        key: Option<&crate::privacy::WorkspaceKey>,
        limits: &BackupLimits,
    ) -> Result<()> {
        match (key, &self.authentication) {
            (Some(key), Some(proof)) => {
                key.verify_backup(uuid(&self.report.instance_id), self.binding(limits)?, proof)
            }
            (None, Some(_)) => Err(crate::privacy::key_required()),
            (Some(_), None) => Err(Error::new(
                "KEY_AUTHENTICATION",
                "backup has no authenticated completion",
            )),
            (None, None) => Ok(()),
        }
    }

    fn binding(&self, limits: &BackupLimits) -> Result<[u8; 32]> {
        let unsigned = Self {
            authentication: None,
            ..self.clone()
        };
        let mut digest = Sha256::new();
        digest.update(b"rowvane engine backup completion v1\0");
        digest.update(encode_complete(&unsigned, limits)?);
        Ok(digest.finalize().into())
    }

    fn validate(&self, limits: &BackupLimits) -> Result<()> {
        if ![
            &self.report.index_sha256,
            &self.report.logical_sha256,
            &self.report.derived_sha256,
        ]
        .into_iter()
        .all(|s| hash_ok(s))
            || self.index_bytes < 64
        {
            return Err(corrupt());
        }
        if self
            .report
            .files
            .checked_add(self.report.directories)
            .is_none_or(|n| n > limits.max_entries as u64)
            || self.report.bytes > limits.max_total_bytes
        {
            return Err(resource());
        }
        Ok(())
    }
}
pub(super) fn encode_complete(v: &BackupComplete, limits: &BackupLimits) -> Result<Vec<u8>> {
    available(limits, 2048)?;
    v.validate(limits)?;
    let r = &v.report;
    let wire = CompleteWire {
        kind: "backup_complete".into(),
        format_version: "2".into(),
        semantic_version: "1".into(),
        instance_id: r.instance_id.clone(),
        commit: DecimalU64::new(r.commit),
        index_bytes: DecimalU64::new(v.index_bytes),
        index_sha256: r.index_sha256.clone(),
        file_count: DecimalU64::new(r.files),
        directory_count: DecimalU64::new(r.directories),
        total_file_bytes: DecimalU64::new(r.bytes),
        logical_sha256: r.logical_sha256.clone(),
        derived_sha256: r.derived_sha256.clone(),
        authentication: v.authentication.clone(),
    };
    encode_envelope(b"RVNBCMP2", b"RVNBEND1", &wire, limits)
}

pub(super) fn decode_complete<R: Read>(
    reader: &mut R,
    limits: &BackupLimits,
) -> Result<BackupComplete> {
    let value = decode_envelope(reader, b"RVNBCMP2", b"RVNBEND1", limits)?;
    for (field, expected, code) in [
        ("format_version", "2", "UNSUPPORTED_BACKUP_FORMAT"),
        ("semantic_version", "1", "UNSUPPORTED_SEMANTICS"),
    ] {
        if let Some(version) = value.get(field).and_then(|v| v.as_str())
            && version != expected
        {
            return Err(Error::new(code, "unsupported backup payload version"));
        }
    }
    let wire: CompleteWire = serde_json::from_value(value).map_err(|_| corrupt())?;
    if wire.kind != "backup_complete" {
        return Err(corrupt());
    }
    let v = BackupComplete {
        index_bytes: wire.index_bytes.get(),
        authentication: wire.authentication,
        report: BackupReport {
            instance_id: wire.instance_id,
            commit: wire.commit.get(),
            files: wire.file_count.get(),
            directories: wire.directory_count.get(),
            bytes: wire.total_file_bytes.get(),
            logical_sha256: wire.logical_sha256,
            derived_sha256: wire.derived_sha256,
            index_sha256: wire.index_sha256,
        },
    };
    v.validate(limits)?;
    Ok(v)
}
pub(in crate::storage) fn encode_envelope<T: Serialize>(
    magic: &[u8; 8],
    end: &[u8; 8],
    value: &T,
    limits: &BackupLimits,
) -> Result<Vec<u8>> {
    let p = payload(value, limits, 2048)?;
    let mut out = vec![0; 32];
    out[..8].copy_from_slice(magic);
    out[8..10].copy_from_slice(&1u16.to_le_bytes());
    out[10..12].copy_from_slice(&32u16.to_le_bytes());
    out[16..24].copy_from_slice(&(p.len() as u64).to_le_bytes());
    out[24..28].copy_from_slice(&crc32c::crc32c(&p).to_le_bytes());
    let crc = crc32c::crc32c(&out[..28]);
    out[28..32].copy_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&p);
    out.extend_from_slice(&(p.len() as u64 + 48).to_le_bytes());
    out.extend_from_slice(end);
    Ok(out)
}
pub(in crate::storage) fn decode_envelope<R: Read>(
    reader: &mut R,
    magic: &[u8; 8],
    end: &[u8; 8],
    limits: &BackupLimits,
) -> Result<serde_json::Value> {
    let mut h = [0; 32];
    exact(reader, &mut h)?;
    if magic == b"RVNBCMP2" && &h[..8] == b"RVNBCMP1" {
        return Err(Error::new(
            "UNSUPPORTED_BACKUP_FORMAT",
            "unprotected pre-release backup format1 is not accepted; preserve it",
        ));
    }
    if &h[..8] != magic {
        return Err(corrupt());
    }
    if h[8..10] != 1u16.to_le_bytes() {
        return Err(Error::new(
            "UNSUPPORTED_BACKUP_FORMAT",
            "unsupported backup envelope",
        ));
    }
    let n = u64::from_le_bytes(h[16..24].try_into().expect("header"));
    if h[10..12] != 32u16.to_le_bytes()
        || h[12..16] != [0; 4]
        || h[28..32] != crc32c::crc32c(&h[..28]).to_le_bytes()
        || n > CAP as u64
    {
        return Err(corrupt());
    }
    if n.saturating_mul(2).saturating_add(512) > available(limits, 0)? {
        return Err(resource());
    }
    let mut p = vec![0; n as usize];
    exact(reader, &mut p)?;
    if h[24..28] != crc32c::crc32c(&p).to_le_bytes() {
        return Err(corrupt());
    }
    let mut footer = [0; 16];
    exact(reader, &mut footer)?;
    if footer[..8] != (n + 48).to_le_bytes() || &footer[8..] != end {
        return Err(corrupt());
    }
    eof(reader)?;
    parse(&p, limits, 0)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum IndexEntry {
    Directory(BackupPath),
    File {
        path: BackupPath,
        bytes: u64,
        sha256: String,
    },
}
impl IndexEntry {
    pub fn path(&self) -> &BackupPath {
        match self {
            Self::Directory(p) | Self::File { path: p, .. } => p,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct IndexSummary {
    pub entries: u64,
    pub files: u64,
    pub directories: u64,
    pub bytes: u64,
    pub index_bytes: u64,
    pub index_sha256: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectoryWire {
    path: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileWire {
    path: String,
    bytes: DecimalU64,
    sha256: String,
}
#[derive(Serialize)]
struct DirectoryRef<'a> {
    path: &'a str,
}
#[derive(Serialize)]
struct FileRef<'a> {
    path: &'a str,
    bytes: DecimalU64,
    sha256: &'a str,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndWire {
    entries: DecimalU64,
    files: DecimalU64,
    directories: DecimalU64,
    bytes: DecimalU64,
}
#[derive(Default)]
struct Order {
    last: Option<BackupPath>,
    directories: Vec<BackupPath>,
}
impl Order {
    fn bytes(&self) -> u64 {
        (self.directories.capacity() * std::mem::size_of::<BackupPath>()
            + std::mem::size_of::<Self>()) as u64
            + self
                .directories
                .iter()
                .map(BackupPath::estimated_bytes)
                .sum::<u64>()
            + self.last.as_ref().map_or(0, BackupPath::estimated_bytes)
    }
    fn accept(&mut self, entry: &IndexEntry, limits: &BackupLimits, held: u64) -> Result<()> {
        let path = entry.path();
        if self.last.as_ref().is_some_and(|p| p >= path) {
            return Err(corrupt());
        }
        while self
            .directories
            .last()
            .is_some_and(|p| Some(p.as_str()) != path.parent())
        {
            self.directories.pop();
        }
        if self.directories.last().map(BackupPath::as_str) != path.parent() {
            return Err(corrupt());
        }
        let extra = path
            .estimated_bytes()
            .saturating_mul(2)
            .saturating_add(4 * std::mem::size_of::<BackupPath>() as u64);
        if self.bytes().saturating_add(extra) > available(limits, held)? {
            return Err(resource());
        }
        self.last = Some(path.clone());
        if matches!(entry, IndexEntry::Directory(_)) {
            self.directories.push(path.clone());
        }
        Ok(())
    }
}
fn index_header(instance: &Id, cut: u64) -> [u8; 64] {
    let mut h = [0; 64];
    h[..8].copy_from_slice(b"RVNBIDX2");
    h[8..10].copy_from_slice(&2u16.to_le_bytes());
    h[10..12].copy_from_slice(&64u16.to_le_bytes());
    h[16..32].copy_from_slice(&uuid(instance));
    h[32..40].copy_from_slice(&cut.to_le_bytes());
    h[40..44].copy_from_slice(&1u32.to_le_bytes());
    h[44..48].copy_from_slice(&(CAP as u32).to_le_bytes());
    let crc = crc32c::crc32c(&h[..60]);
    h[60..64].copy_from_slice(&crc.to_le_bytes());
    h
}
fn record_header(kind: u16, ordinal: u64, n: usize) -> [u8; 32] {
    let mut h = [0; 32];
    h[..8].copy_from_slice(b"RVNBREC1");
    h[8..10].copy_from_slice(&1u16.to_le_bytes());
    h[10..12].copy_from_slice(&kind.to_le_bytes());
    h[12..16].copy_from_slice(&32u32.to_le_bytes());
    h[16..24].copy_from_slice(&ordinal.to_le_bytes());
    h[24..28].copy_from_slice(&(n as u32).to_le_bytes());
    let crc = crc32c::crc32c(&h[..28]);
    h[28..32].copy_from_slice(&crc.to_le_bytes());
    h
}
fn record_footer(p: &[u8]) -> [u8; 16] {
    let mut f = [0; 16];
    f[..8].copy_from_slice(&(p.len() as u64 + 48).to_le_bytes());
    f[8..12].copy_from_slice(&crc32c::crc32c(p).to_le_bytes());
    f[12..].copy_from_slice(b"BKP1");
    f
}
#[derive(Default)]
struct Counts {
    entries: u64,
    files: u64,
    directories: u64,
    bytes: u64,
}
impl Counts {
    fn entry(&mut self, e: &IndexEntry, limits: &BackupLimits) -> Result<()> {
        self.entries = self.entries.checked_add(1).ok_or_else(resource)?;
        match e {
            IndexEntry::Directory(_) => {
                self.directories = self.directories.checked_add(1).ok_or_else(resource)?
            }
            IndexEntry::File { bytes, sha256, .. } => {
                if !hash_ok(sha256) {
                    return Err(corrupt());
                }
                self.files = self.files.checked_add(1).ok_or_else(resource)?;
                self.bytes = self.bytes.checked_add(*bytes).ok_or_else(resource)?;
            }
        }
        if self.entries > limits.max_entries as u64 || self.bytes > limits.max_total_bytes {
            return Err(resource());
        }
        Ok(())
    }
    fn end(&self) -> EndWire {
        EndWire {
            entries: DecimalU64::new(self.entries),
            files: DecimalU64::new(self.files),
            directories: DecimalU64::new(self.directories),
            bytes: DecimalU64::new(self.bytes),
        }
    }
    fn summary(&self, n: u64, hash: Sha256) -> IndexSummary {
        IndexSummary {
            entries: self.entries,
            files: self.files,
            directories: self.directories,
            bytes: self.bytes,
            index_bytes: n,
            index_sha256: format!("{:x}", hash.finalize()),
        }
    }
}
struct Output<W> {
    inner: W,
    hash: Sha256,
    bytes: u64,
}
impl<W: Write> Write for Output<W> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(b)?;
        self.bytes = self
            .bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("backup byte counter overflow"))?;
        self.hash.update(&b[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
struct Input<'a, R> {
    inner: &'a mut R,
    hash: Sha256,
    bytes: u64,
}
impl<R: Read> Read for Input<'_, R> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(b)?;
        self.bytes = self
            .bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("backup byte counter overflow"))?;
        self.hash.update(&b[..n]);
        Ok(n)
    }
}
pub(super) fn read_index<R: Read>(
    reader: &mut R,
    instance: &Id,
    cut: u64,
    limits: &BackupLimits,
    mut visit: impl FnMut(&IndexEntry) -> Result<()>,
) -> Result<IndexSummary> {
    available(limits, 0)?;
    let mut input = Input {
        inner: reader,
        hash: Sha256::new(),
        bytes: 0,
    };
    let mut h = [0; 64];
    exact(&mut input, &mut h)?;
    if &h[..8] == b"RVNBIDX1" {
        return Err(Error::new(
            "UNSUPPORTED_BACKUP_FORMAT",
            "unprotected pre-release backup index1 is not accepted; preserve it",
        ));
    }
    if &h[..8] != b"RVNBIDX2" {
        return Err(corrupt());
    }
    if h[8..10] != 2u16.to_le_bytes() {
        return Err(Error::new(
            "UNSUPPORTED_BACKUP_FORMAT",
            "unsupported backup index",
        ));
    }
    if h[40..44] != 1u32.to_le_bytes() {
        return Err(Error::new(
            "UNSUPPORTED_SEMANTICS",
            "unsupported backup index semantics",
        ));
    }
    if h != index_header(instance, cut) {
        return Err(corrupt());
    }
    let mut order = Order::default();
    let mut counts = Counts::default();
    loop {
        let ordinal = counts.entries.checked_add(1).ok_or_else(resource)?;
        let mut h = [0; 32];
        exact(&mut input, &mut h)?;
        let kind = u16::from_le_bytes(h[10..12].try_into().expect("header"));
        let n = u32::from_le_bytes(h[24..28].try_into().expect("header")) as usize;
        if h[8..10] != 1u16.to_le_bytes() {
            return Err(Error::new(
                "UNSUPPORTED_BACKUP_FORMAT",
                "unsupported backup record",
            ));
        }
        if !(1..=3).contains(&kind) || n > CAP || h != record_header(kind, ordinal, n) {
            return Err(corrupt());
        }
        let held = order.bytes();
        if (n as u64).saturating_mul(2).saturating_add(512) > available(limits, held)? {
            return Err(resource());
        }
        let mut p = vec![0; n];
        exact(&mut input, &mut p)?;
        let mut f = [0; 16];
        exact(&mut input, &mut f)?;
        if f != record_footer(&p) {
            return Err(corrupt());
        }
        let v = parse(&p, limits, held)?;
        if kind == 3 {
            let end: EndWire = serde_json::from_value(v).map_err(|_| corrupt())?;
            if end.entries.get() != counts.entries
                || end.files.get() != counts.files
                || end.directories.get() != counts.directories
                || end.bytes.get() != counts.bytes
            {
                return Err(corrupt());
            }
            eof(&mut input)?;
            return Ok(counts.summary(input.bytes, input.hash));
        }
        let e = if kind == 1 {
            let w: DirectoryWire = serde_json::from_value(v).map_err(|_| corrupt())?;
            IndexEntry::Directory(BackupPath::new(&w.path, limits)?)
        } else {
            let w: FileWire = serde_json::from_value(v).map_err(|_| corrupt())?;
            IndexEntry::File {
                path: BackupPath::new(&w.path, limits)?,
                bytes: w.bytes.get(),
                sha256: w.sha256,
            }
        };
        order.accept(&e, limits, p.len() as u64)?;
        counts.entry(&e, limits)?;
        visit(&e)?;
    }
}
pub(super) struct IndexWriter<W: Write> {
    out: Output<W>,
    limits: BackupLimits,
    counts: Counts,
    order: Order,
}
impl<W: Write> IndexWriter<W> {
    pub fn new(writer: W, instance: &Id, cut: u64, limits: &BackupLimits) -> Result<Self> {
        available(limits, 0)?;
        let mut out = Output {
            inner: writer,
            hash: Sha256::new(),
            bytes: 0,
        };
        out.write_all(&index_header(instance, cut))
            .map_err(|_| io_error())?;
        Ok(Self {
            out,
            limits: limits.clone(),
            counts: Counts::default(),
            order: Order::default(),
        })
    }
    fn record<T: Serialize>(&mut self, kind: u16, v: &T, retained: u64) -> Result<()> {
        let p = payload(v, &self.limits, retained.saturating_add(self.order.bytes()))?;
        let ordinal = if kind == 3 {
            self.counts.entries.checked_add(1).ok_or_else(resource)?
        } else {
            self.counts.entries
        };
        self.out
            .write_all(&record_header(kind, ordinal, p.len()))
            .and_then(|_| self.out.write_all(&p))
            .and_then(|_| self.out.write_all(&record_footer(&p)))
            .map_err(|_| io_error())
    }
    pub fn append(&mut self, entry: &IndexEntry, retained: u64) -> Result<()> {
        self.order.accept(entry, &self.limits, retained)?;
        self.counts.entry(entry, &self.limits)?;
        match entry {
            IndexEntry::Directory(p) => {
                self.record(1, &DirectoryRef { path: p.as_str() }, retained)
            }
            IndexEntry::File {
                path,
                bytes,
                sha256,
            } => self.record(
                2,
                &FileRef {
                    path: path.as_str(),
                    bytes: DecimalU64::new(*bytes),
                    sha256,
                },
                retained,
            ),
        }
    }
    pub fn finish(mut self) -> Result<(W, IndexSummary)> {
        self.record(3, &self.counts.end(), 0)?;
        let summary = self.counts.summary(self.out.bytes, self.out.hash);
        Ok((self.out.inner, summary))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    const INDEX: &[u8] = include_bytes!("../../../tests/fixtures/backup/INDEX-v2.bin");
    const COMPLETE: &[u8] = include_bytes!("../../../tests/fixtures/backup/COMPLETE-v2.bin");
    fn expected() -> BackupComplete {
        BackupComplete {
            index_bytes: 1282,
            authentication: None,
            report: BackupReport {
                instance_id: Id::new("11111111-1111-4111-8111-111111111111").unwrap(),
                commit: 0,
                files: 5,
                directories: 4,
                bytes: 1087,
                index_sha256: "4b8e39e19270b78325da2019923aba2deb393d65310d05b19386b977666998c0"
                    .into(),
                logical_sha256: "73200de24bf552af70f2a0f9579d26acfb51f71eea7c6825d6124d1c4af37b8f"
                    .into(),
                derived_sha256: "1e2e1a67b95e3f4e38050edee4a4aed7a032d8a48cb5c17243ba441e987b6e02"
                    .into(),
            },
        }
    }

    #[test]
    fn encrypted_completion_binds_the_index_and_its_captured_cut() {
        let limits = BackupLimits::default();
        let key = crate::privacy::WorkspaceKey::generate().unwrap();
        let mut complete = expected();
        assert_eq!(
            complete.verify(Some(&key), &limits).unwrap_err().code,
            "KEY_AUTHENTICATION"
        );
        complete.sign(&key, &limits).unwrap();
        let encoded = encode_complete(&complete, &limits).unwrap();
        let complete = decode_complete(&mut Cursor::new(encoded), &limits).unwrap();
        complete.verify(Some(&key), &limits).unwrap();
        assert_eq!(
            complete.verify(None, &limits).unwrap_err().code,
            "KEY_REQUIRED"
        );
        for altered in [
            BackupReport {
                commit: 1,
                ..complete.report.clone()
            },
            BackupReport {
                index_sha256: "a".repeat(64),
                ..complete.report.clone()
            },
        ] {
            let replacement = BackupComplete {
                report: altered,
                ..complete.clone()
            };
            assert_eq!(
                replacement.verify(Some(&key), &limits).unwrap_err().code,
                "KEY_AUTHENTICATION"
            );
        }
    }
    #[test]
    fn complete_matches_independent_golden_and_every_truncation_corruption_refuses() {
        let limits = BackupLimits::default();
        assert_eq!(encode_complete(&expected(), &limits).unwrap(), COMPLETE);
        assert_eq!(
            decode_complete(&mut Cursor::new(COMPLETE), &limits).unwrap(),
            expected()
        );
        for n in 0..COMPLETE.len() {
            assert!(
                decode_complete(&mut Cursor::new(&COMPLETE[..n]), &limits).is_err(),
                "truncation{n}"
            );
            let mut damaged = COMPLETE.to_vec();
            damaged[n] ^= 1;
            assert!(
                decode_complete(&mut Cursor::new(damaged), &limits).is_err(),
                "corruption{n}"
            );
        }
        let mut trailing = COMPLETE.to_vec();
        trailing.push(0);
        assert!(decode_complete(&mut Cursor::new(trailing), &limits).is_err());
    }
    #[test]
    fn index_roundtrips_independent_golden_and_every_truncation_corruption_refuses() {
        let limits = BackupLimits::default();
        let complete = expected();
        let mut entries = Vec::new();
        let summary = read_index(
            &mut Cursor::new(INDEX),
            &complete.report.instance_id,
            0,
            &limits,
            |e| {
                entries.push(e.clone());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            (
                summary.entries,
                summary.files,
                summary.directories,
                summary.bytes
            ),
            (9, 5, 4, 1087)
        );
        assert_eq!(summary.index_bytes, 1282);
        assert_eq!(summary.index_sha256, complete.report.index_sha256);
        let mut writer =
            IndexWriter::new(Vec::new(), &complete.report.instance_id, 0, &limits).unwrap();
        for e in &entries {
            writer.append(e, 0).unwrap();
        }
        let (bytes, encoded) = writer.finish().unwrap();
        assert_eq!(bytes, INDEX);
        assert_eq!(encoded, summary);
        for n in 0..INDEX.len() {
            assert!(
                read_index(
                    &mut Cursor::new(&INDEX[..n]),
                    &complete.report.instance_id,
                    0,
                    &limits,
                    |_| Ok(())
                )
                .is_err(),
                "truncation{n}"
            );
            let mut bad = INDEX.to_vec();
            bad[n] ^= 1;
            assert!(
                read_index(
                    &mut Cursor::new(bad),
                    &complete.report.instance_id,
                    0,
                    &limits,
                    |_| Ok(())
                )
                .is_err(),
                "corruption{n}"
            );
        }
    }
}
#[cfg(test)]
mod hostile_tests {
    use super::*;
    use std::io::Cursor;
    const INDEX: &[u8] = include_bytes!("../../../tests/fixtures/backup/INDEX-v2.bin");
    const COMPLETE: &[u8] = include_bytes!("../../../tests/fixtures/backup/COMPLETE-v2.bin");
    fn id() -> Id {
        Id::new("11111111-1111-4111-8111-111111111111").unwrap()
    }
    fn replace_record(ordinal: u64, change: impl FnOnce(&mut serde_json::Value)) -> Vec<u8> {
        let mut out = INDEX[..64].to_vec();
        let mut offset = 64;
        let mut change = Some(change);
        while offset < INDEX.len() {
            let h = &INDEX[offset..offset + 32];
            let n = u32::from_le_bytes(h[24..28].try_into().unwrap()) as usize;
            let ord = u64::from_le_bytes(h[16..24].try_into().unwrap());
            let kind = u16::from_le_bytes(h[10..12].try_into().unwrap());
            let end = offset + 48 + n;
            if ord == ordinal {
                let mut v = serde_json::from_slice(&INDEX[offset + 32..offset + 32 + n]).unwrap();
                change.take().unwrap()(&mut v);
                let p = serde_json::to_vec(&v).unwrap();
                out.extend_from_slice(&record_header(kind, ord, p.len()));
                out.extend_from_slice(&p);
                out.extend_from_slice(&record_footer(&p));
            } else {
                out.extend_from_slice(&INDEX[offset..end]);
            }
            offset = end;
        }
        out
    }
    #[test]
    fn checksummed_paths_duplicates_parent_files_end_counts_and_unknown_fields_refuse() {
        for bad in ["../IDENTITY", "/IDENTITY", "a//b", "a/./b", "a\\b", "C:/x"] {
            let b = replace_record(1, |v| v["path"] = serde_json::json!(bad));
            assert_eq!(
                read_index(
                    &mut Cursor::new(b),
                    &id(),
                    0,
                    &BackupLimits::default(),
                    |_| Ok(())
                )
                .unwrap_err()
                .code,
                "BACKUP_PATH_UNSAFE"
            );
        }
        for bad in ["IDENTITY", "IDENTITY/x"] {
            let b = replace_record(2, |v| v["path"] = serde_json::json!(bad));
            assert!(
                read_index(
                    &mut Cursor::new(b),
                    &id(),
                    0,
                    &BackupLimits::default(),
                    |_| Ok(())
                )
                .is_err()
            );
        }
        for field in ["entries", "files", "directories", "bytes"] {
            let b = replace_record(10, |v| v[field] = serde_json::json!("0"));
            assert!(
                read_index(
                    &mut Cursor::new(b),
                    &id(),
                    0,
                    &BackupLimits::default(),
                    |_| Ok(())
                )
                .is_err()
            );
        }
        let b = replace_record(1, |v| v["unknown"] = serde_json::json!(true));
        assert!(
            read_index(
                &mut Cursor::new(b),
                &id(),
                0,
                &BackupLimits::default(),
                |_| Ok(())
            )
            .is_err()
        );
        let mut b = INDEX.to_vec();
        b.push(0);
        assert!(
            read_index(
                &mut Cursor::new(b),
                &id(),
                0,
                &BackupLimits::default(),
                |_| Ok(())
            )
            .is_err()
        );
        for (offset, value, code) in [
            (8, 3u32, "UNSUPPORTED_BACKUP_FORMAT"),
            (40, 2, "UNSUPPORTED_SEMANTICS"),
        ] {
            let mut b = INDEX.to_vec();
            if offset == 8 {
                b[offset..offset + 2].copy_from_slice(&(value as u16).to_le_bytes());
            } else {
                b[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
            }
            let crc = crc32c::crc32c(&b[..60]);
            b[60..64].copy_from_slice(&crc.to_le_bytes());
            assert_eq!(
                read_index(
                    &mut Cursor::new(b),
                    &id(),
                    0,
                    &BackupLimits::default(),
                    |_| Ok(())
                )
                .unwrap_err()
                .code,
                code
            );
        }
    }
    struct Short<R> {
        inner: R,
        calls: usize,
    }
    impl<R: Read> Read for Short<R> {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.calls += 1;
            if self.calls.is_multiple_of(3) {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let n = b.len().min(3);
            self.inner.read(&mut b[..n])
        }
    }
    struct ShortWrite {
        bytes: Vec<u8>,
        calls: usize,
        fail: bool,
    }
    impl Write for ShortWrite {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            if self.fail {
                return Err(io::Error::other("synthetic ENOSPC"));
            }
            if self.calls.is_multiple_of(3) {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let n = b.len().min(3);
            self.bytes.extend_from_slice(&b[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    struct BeforeBody {
        prefix: Cursor<Vec<u8>>,
    }
    impl Read for BeforeBody {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            assert!(
                (self.prefix.position() as usize) < self.prefix.get_ref().len(),
                "read body before quota"
            );
            self.prefix.read(b)
        }
    }
    #[test]
    fn short_interrupted_io_and_resource_admission_before_body_are_real() {
        let limits = BackupLimits::default();
        let complete = decode_complete(
            &mut Short {
                inner: Cursor::new(COMPLETE),
                calls: 0,
            },
            &limits,
        )
        .unwrap();
        let mut entries = Vec::new();
        let summary = read_index(
            &mut Short {
                inner: Cursor::new(INDEX),
                calls: 0,
            },
            &id(),
            0,
            &limits,
            |e| {
                entries.push(e.clone());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(summary.index_sha256, complete.report.index_sha256);
        let mut writer = IndexWriter::new(
            ShortWrite {
                bytes: Vec::new(),
                calls: 0,
                fail: false,
            },
            &id(),
            0,
            &limits,
        )
        .unwrap();
        for e in entries {
            writer.append(&e, 0).unwrap();
        }
        let (out, _) = writer.finish().unwrap();
        assert_eq!(out.bytes, INDEX);
        assert!(
            IndexWriter::new(
                ShortWrite {
                    bytes: Vec::new(),
                    calls: 0,
                    fail: true
                },
                &id(),
                0,
                &limits
            )
            .is_err()
        );
        let limits = BackupLimits {
            max_staged_bytes: 32 * 1024,
            ..limits
        };
        let mut prefix = INDEX[..64].to_vec();
        prefix.extend_from_slice(&record_header(1, 1, CAP));
        assert_eq!(
            read_index(
                &mut BeforeBody {
                    prefix: Cursor::new(prefix)
                },
                &id(),
                0,
                &limits,
                |_| Ok(())
            )
            .unwrap_err()
            .code,
            "BACKUP_RESOURCE_LIMIT"
        );
        let mut prefix = COMPLETE[..32].to_vec();
        prefix[16..24].copy_from_slice(&(CAP as u64).to_le_bytes());
        let crc = crc32c::crc32c(&prefix[..28]);
        prefix[28..32].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_complete(
                &mut BeforeBody {
                    prefix: Cursor::new(prefix)
                },
                &limits
            )
            .unwrap_err()
            .code,
            "BACKUP_RESOURCE_LIMIT"
        );
    }
}

#[cfg(test)]
mod protected_compat_tests {
    use super::*;
    #[test]
    fn unsafe_v1_package_format_is_explicitly_unsupported_and_evidence_is_untouched() {
        let legacy = include_bytes!("../../../tests/fixtures/backup/COMPLETE-v1.bin");
        let e = decode_complete(&mut std::io::Cursor::new(legacy), &BackupLimits::default())
            .unwrap_err();
        assert_eq!(e.code, "UNSUPPORTED_BACKUP_FORMAT");
        let legacy = include_bytes!("../../../tests/fixtures/backup/INDEX-v1.bin");
        let e = read_index(
            &mut std::io::Cursor::new(legacy),
            &Id::new("11111111-1111-4111-8111-111111111111").unwrap(),
            0,
            &BackupLimits::default(),
            |_| Ok(()),
        )
        .unwrap_err();
        assert_eq!(e.code, "UNSUPPORTED_BACKUP_FORMAT");
    }
}
