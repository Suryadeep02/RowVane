use super::path::BackupPath;
use super::*;
use crate::{journal::JournalIo, limits::Limits};
use std::{ffi::OsString, io::Read};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Side {
    Source,
    Data,
    Package,
}
#[derive(Clone, Debug)]
pub(super) struct TreeEntry {
    pub name: OsString,
    pub kind: StorageEntryKind,
    pub bytes: u64,
}
pub(super) trait CopyIo {
    type Reader: Read;
    type File: JournalIo;
    fn workspace_key(&self) -> Option<&crate::privacy::WorkspaceKey> {
        None
    }
    fn prepare_target(&mut self) -> Result<()>;
    fn list(
        &mut self,
        side: Side,
        path: Option<&BackupPath>,
        max_entries: usize,
        max_bytes: u64,
    ) -> Result<Vec<TreeEntry>>;
    fn kind(&mut self, side: Side, path: &BackupPath) -> Result<StorageEntryKind>;
    fn read(&mut self, side: Side, path: &BackupPath) -> Result<Self::Reader>;
    fn read_source_index(&mut self) -> Result<Self::Reader>;
    fn create_dir(&mut self, path: &BackupPath) -> Result<()>;
    fn create_file(&mut self, side: Side, path: &BackupPath) -> Result<Self::File>;
    fn sync_dir(&mut self, side: Side, path: Option<&BackupPath>) -> Result<()>;
    fn rename_completion(&mut self) -> Result<()>;
    fn sync_parent(&mut self) -> Result<()>;
    // Retain the copied-directory guard until this adapter is dropped, so file
    // verification and publication cannot race a normal engine writer.
    fn inspect_data(&mut self, limits: &Limits) -> Result<ColdSourceReport>;
}
use super::format::{
    BackupComplete, IndexEntry, IndexSummary, IndexWriter, decode_complete, encode_complete,
    read_index,
};
#[cfg(unix)]
use super::native::NativeCopyIo;
use sha2::{Digest, Sha256};
use std::io::{self, Write};
const CONTROL: u64 = 32768;
fn corrupt() -> Error {
    Error::new(
        "CORRUPT_BACKUP",
        "backup files, index and inspected history disagree",
    )
}
fn io_error() -> Error {
    Error::new(
        "BACKUP_IO",
        "backup copy/readback failed; preserve partial evidence",
    )
}
fn unsupported() -> Error {
    Error::new(
        "BACKUP_UNSUPPORTED_ENTRY",
        "backup cannot copy a symbolic link, special or nonUTF8 entry",
    )
}
fn control(name: &str) -> BackupPath {
    BackupPath::new(name, &BackupLimits::default()).expect("fixed control path")
}
struct Frame {
    path: Option<BackupPath>,
    entries: std::vec::IntoIter<TreeEntry>,
    bytes: u64,
}
fn retained(frames: &Vec<Frame>) -> u64 {
    frames
        .iter()
        .map(|f| {
            f.bytes
                .saturating_add(f.path.as_ref().map_or(0, BackupPath::estimated_bytes))
        })
        .fold(
            (frames.capacity() * std::mem::size_of::<Frame>()) as u64,
            u64::saturating_add,
        )
}
fn list_frame<I: CopyIo>(
    io: &mut I,
    side: Side,
    path: Option<BackupPath>,
    visited: u64,
    limits: &BackupLimits,
    held: u64,
) -> Result<Frame> {
    let overhead = CONTROL
        .saturating_add(held)
        .saturating_add(path.as_ref().map_or(0, BackupPath::estimated_bytes))
        .saturating_add(4 * std::mem::size_of::<Frame>() as u64);
    let available = limits
        .max_staged_bytes
        .checked_sub(overhead)
        .ok_or_else(resource)?;
    let remaining = limits
        .max_entries
        .checked_sub(usize::try_from(visited).map_err(|_| resource())?)
        .ok_or_else(resource)?;
    let mut entries = io.list(side, path.as_ref(), remaining, available)?;
    let bytes = entries.iter().map(|e| e.name.capacity() as u64).fold(
        (entries.capacity() * std::mem::size_of::<TreeEntry>()) as u64,
        u64::saturating_add,
    );
    if bytes > available {
        return Err(resource());
    }
    entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    if entries.windows(2).any(|w| w[0].name == w[1].name) {
        return Err(corrupt());
    }
    for entry in &entries {
        if !matches!(
            entry.kind,
            StorageEntryKind::File | StorageEntryKind::Directory
        ) || entry.name.to_str().is_none()
        {
            return Err(unsupported());
        }
    }
    Ok(Frame {
        path,
        entries: entries.into_iter(),
        bytes,
    })
}
fn child(
    parent: Option<&BackupPath>,
    name: &std::ffi::OsStr,
    limits: &BackupLimits,
    held: u64,
) -> Result<BackupPath> {
    let name = name.to_str().ok_or_else(unsupported)?;
    if name.is_empty() || name.contains('/') || name == "." || name == ".." {
        return Err(Error::new(
            "BACKUP_PATH_UNSAFE",
            "directory iterator returned an invalid component",
        ));
    }
    let len = parent
        .map_or(0, |p| p.as_str().len() + 1)
        .saturating_add(name.len());
    if len > limits.max_path_bytes
        || CONTROL
            .saturating_add(held)
            .saturating_add((len as u64).saturating_mul(4))
            > limits.max_staged_bytes
    {
        return Err(resource());
    }
    let mut text = String::new();
    text.try_reserve_exact(len).map_err(|_| resource())?;
    if let Some(p) = parent {
        text.push_str(p.as_str());
        text.push('/');
    }
    text.push_str(name);
    BackupPath::new(&text, limits)
}
pub(super) fn hash_file(mut reader: impl Read, maximum: u64) -> Result<(u64, String)> {
    let mut buffer = [0; 8192];
    let mut bytes = 0u64;
    let mut hash = Sha256::new();
    loop {
        let n = match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(io_error()),
        };
        bytes = bytes.checked_add(n as u64).ok_or_else(resource)?;
        if bytes > maximum {
            return Err(corrupt());
        }
        hash.update(&buffer[..n]);
    }
    Ok((bytes, format!("{:x}", hash.finalize())))
}
pub(super) fn copy_file<I: CopyIo>(io: &mut I, path: &BackupPath, expected: u64) -> Result<String> {
    let mut reader = io.read(Side::Source, path)?;
    let mut writer = io.create_file(Side::Data, path)?;
    let mut buffer = [0; 8192];
    let mut bytes = 0u64;
    let mut hash = Sha256::new();
    loop {
        let n = match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(io_error()),
        };
        bytes = bytes.checked_add(n as u64).ok_or_else(resource)?;
        if bytes > expected {
            return Err(corrupt());
        }
        writer.write_all(&buffer[..n]).map_err(|_| io_error())?;
        hash.update(&buffer[..n]);
    }
    if bytes != expected {
        return Err(corrupt());
    }
    writer.sync_all().map_err(|_| io_error())?;
    drop(writer);
    drop(reader);
    let hash = format!("{:x}", hash.finalize());
    let (reread, actual) = hash_file(io.read(Side::Data, path)?, expected)?;
    if reread != expected || actual != hash {
        return Err(corrupt());
    }
    Ok(hash)
}
fn check_summary(summary: &IndexSummary, complete: &BackupComplete) -> Result<()> {
    let r = &complete.report;
    if summary.index_bytes != complete.index_bytes
        || summary.index_sha256 != r.index_sha256
        || summary.files != r.files
        || summary.directories != r.directories
        || summary.bytes != r.bytes
    {
        return Err(corrupt());
    }
    Ok(())
}
fn check_history<I: CopyIo>(
    io: &mut I,
    r: &BackupReport,
    recovery: &Limits,
    limits: &BackupLimits,
) -> Result<()> {
    let mut recovery = recovery.clone();
    recovery.max_staged_bytes = recovery.max_staged_bytes.min(
        limits
            .max_staged_bytes
            .checked_sub(CONTROL)
            .ok_or_else(resource)?,
    );
    let state = io.inspect_data(&recovery)?;
    if state.instance_id != r.instance_id
        || state.commit != r.commit
        || state.logical_sha256 != r.logical_sha256
        || state.derived_sha256 != r.derived_sha256
    {
        return Err(corrupt());
    }
    Ok(())
}
pub(super) struct TreeWalk {
    frames: Vec<Frame>,
    seen: u64,
    bytes: u64,
}
impl TreeWalk {
    pub(super) fn new<I: CopyIo>(io: &mut I, side: Side, limits: &BackupLimits) -> Result<Self> {
        Ok(Self {
            frames: vec![list_frame(io, side, None, 0, limits, 0)?],
            seen: 0,
            bytes: 0,
        })
    }
    pub(super) fn workspace(&self) -> u64 {
        retained(&self.frames)
    }
    pub(super) fn next<I: CopyIo>(
        &mut self,
        io: &mut I,
        side: Side,
        limits: &BackupLimits,
    ) -> Result<Option<(BackupPath, TreeEntry)>> {
        loop {
            let held = retained(&self.frames);
            let Some(frame) = self.frames.last_mut() else {
                return Ok(None);
            };
            let Some(entry) = frame.entries.next() else {
                self.frames.pop();
                continue;
            };
            let path = child(frame.path.as_ref(), &entry.name, limits, held)?;
            self.seen = self.seen.checked_add(1).ok_or_else(resource)?;
            if self.seen > limits.max_entries as u64 {
                return Err(resource());
            }
            if entry.kind == StorageEntryKind::Directory {
                let frame = list_frame(io, side, Some(path.clone()), self.seen, limits, held)?;
                self.frames.try_reserve(1).map_err(|_| resource())?;
                self.frames.push(frame);
            } else {
                self.bytes = self.bytes.checked_add(entry.bytes).ok_or_else(resource)?;
                if self.bytes > limits.max_total_bytes {
                    return Err(resource());
                }
            }
            return Ok(Some((path, entry)));
        }
    }
}
fn verify_index_side<I: CopyIo>(
    io: &mut I,
    complete: &BackupComplete,
    limits: &BackupLimits,
    side: Side,
) -> Result<()> {
    let mut reader = io.read(Side::Package, &control("INDEX"))?;
    let mut index_limits = limits.clone();
    index_limits.max_staged_bytes = limits.max_staged_bytes / 2;
    let mut tree_limits = limits.clone();
    tree_limits.max_staged_bytes = limits.max_staged_bytes - index_limits.max_staged_bytes;
    let mut walk = TreeWalk::new(io, side, &tree_limits)?;
    let summary = read_index(
        &mut reader,
        &complete.report.instance_id,
        complete.report.commit,
        &index_limits,
        |indexed| {
            let (physical, entry) = walk.next(io, side, &tree_limits)?.ok_or_else(corrupt)?;
            match indexed {
                IndexEntry::Directory(path) => {
                    if physical != *path
                        || entry.kind != StorageEntryKind::Directory
                        || io.kind(side, path)? != StorageEntryKind::Directory
                    {
                        return Err(corrupt());
                    }
                }
                IndexEntry::File {
                    path,
                    bytes,
                    sha256,
                } => {
                    if physical != *path
                        || entry.kind != StorageEntryKind::File
                        || entry.bytes != *bytes
                    {
                        return Err(corrupt());
                    }
                    let (n, sha) = hash_file(io.read(side, path)?, *bytes)?;
                    if n != *bytes || sha != *sha256 {
                        return Err(corrupt());
                    }
                }
            }
            Ok(())
        },
    )?;
    if walk.next(io, side, &tree_limits)?.is_some() {
        return Err(corrupt());
    }
    check_summary(&summary, complete)
}
fn verify_index<I: CopyIo>(
    io: &mut I,
    complete: &BackupComplete,
    limits: &BackupLimits,
) -> Result<()> {
    verify_index_side(io, complete, limits, Side::Data)
}
pub(super) fn copy_tree<I: CopyIo>(
    io: &mut I,
    limits: &BackupLimits,
    mut visit: impl FnMut(&mut I, &BackupPath, &TreeEntry, u64) -> Result<()>,
) -> Result<()> {
    if limits.max_staged_bytes < CONTROL.saturating_mul(2) {
        return Err(resource());
    }
    let mut frames = Vec::new();
    frames.push(list_frame(io, Side::Source, None, 0, limits, 0)?);
    let mut seen = 0u64;
    let mut bytes = 0u64;
    while !frames.is_empty() {
        let held = retained(&frames);
        let step = {
            let frame = frames.last_mut().expect("frame");
            frame
                .entries
                .next()
                .map(|entry| (entry, frame.path.as_ref()))
        };
        let Some((entry, parent)) = step else {
            let frame = frames.pop().expect("frame");
            io.sync_dir(Side::Data, frame.path.as_ref())?;
            continue;
        };
        let path = child(parent, &entry.name, limits, held)?;
        seen = seen.checked_add(1).ok_or_else(resource)?;
        if seen > limits.max_entries as u64 {
            return Err(resource());
        }
        if entry.kind == StorageEntryKind::Directory {
            io.create_dir(&path)?;
            visit(io, &path, &entry, held)?;
            let frame = list_frame(io, Side::Source, Some(path), seen, limits, held)?;
            frames.try_reserve(1).map_err(|_| resource())?;
            frames.push(frame);
        } else {
            bytes = bytes.checked_add(entry.bytes).ok_or_else(resource)?;
            if bytes > limits.max_total_bytes {
                return Err(resource());
            }
            visit(io, &path, &entry, held)?;
        }
    }
    drop(frames);
    Ok(())
}
#[cfg(test)]
pub(super) fn copy_package<I: CopyIo>(
    io: &mut I,
    source: &ColdSourceReport,
    recovery: &Limits,
    limits: &BackupLimits,
) -> Result<BackupReport> {
    copy_package_observed(io, source, recovery, limits, &mut |_| {})
}
pub(super) fn copy_package_observed<I: CopyIo>(
    io: &mut I,
    source: &ColdSourceReport,
    recovery: &Limits,
    limits: &BackupLimits,
    observe: &mut impl FnMut(BackupPoint),
) -> Result<BackupReport> {
    if limits.max_staged_bytes < CONTROL.saturating_mul(2) {
        return Err(resource());
    }
    io.prepare_target()?;
    observe(BackupPoint::TargetPrepared);
    let file = io.create_file(Side::Package, &control("INDEX"))?;
    let mut index = IndexWriter::new(file, &source.instance_id, source.commit, limits)?;
    copy_tree(io, limits, |io, path, entry, held| {
        if entry.kind == StorageEntryKind::Directory {
            index.append(&IndexEntry::Directory(path.clone()), held)
        } else {
            let sha = copy_file(io, path, entry.bytes)?;
            index.append(
                &IndexEntry::File {
                    path: path.clone(),
                    bytes: entry.bytes,
                    sha256: sha,
                },
                held,
            )
        }
    })?;
    observe(BackupPoint::FilesCopied);
    let (mut file, summary) = index.finish()?;
    file.sync_all().map_err(|_| io_error())?;
    drop(file);
    observe(BackupPoint::IndexSynchronized);
    let report = BackupReport {
        instance_id: source.instance_id.clone(),
        commit: source.commit,
        files: summary.files,
        directories: summary.directories,
        bytes: summary.bytes,
        logical_sha256: source.logical_sha256.clone(),
        derived_sha256: source.derived_sha256.clone(),
        index_sha256: summary.index_sha256.clone(),
    };
    let mut complete = BackupComplete {
        report: report.clone(),
        index_bytes: summary.index_bytes,
        authentication: None,
    };
    if let Some(key) = io.workspace_key() {
        complete.sign(key, limits)?;
    }
    check_history(io, &report, recovery, limits)?;
    observe(BackupPoint::HistoryVerified);
    verify_index_side(io, &complete, limits, Side::Source)?;
    verify_index(io, &complete, limits)?;
    observe(BackupPoint::IndexVerified);
    // Flush dependency names (INDEX/data) before publishing completion authority.
    io.sync_dir(Side::Package, None)?;
    observe(BackupPoint::DependenciesSynchronized);
    let encoded = encode_complete(&complete, limits)?;
    let mut file = io.create_file(Side::Package, &control("COMPLETE.tmp"))?;
    file.write_all(&encoded).map_err(|_| io_error())?;
    observe(BackupPoint::CompletionWritten);
    file.sync_all().map_err(|_| io_error())?;
    observe(BackupPoint::CompletionSynchronized);
    drop(file);
    // Completion itself is reread before its rename, too.
    let mut reread = io.read(Side::Package, &control("COMPLETE.tmp"))?;
    let decoded = decode_complete(&mut reread, limits)?;
    if decoded != complete {
        return Err(corrupt());
    }
    drop(reread);
    observe(BackupPoint::CompletionVerified);
    let publication = (|| {
        io.rename_completion()?;
        observe(BackupPoint::CompletionReplaced);
        io.sync_dir(Side::Package, None)?;
        observe(BackupPoint::RootSynchronized);
        io.sync_parent()?;
        observe(BackupPoint::ParentSynchronized);
        Ok::<(), Error>(())
    })();
    if publication.is_err() {
        return Err(Error::new(
            "BACKUP_OUTCOME_UNKNOWN",
            "completion publication may have survived; verify the package and preserve it, never overwrite this attempt",
        ));
    }
    Ok(report)
}
pub(super) fn verify_package<I: CopyIo>(
    io: &mut I,
    recovery: &Limits,
    limits: &BackupLimits,
) -> Result<BackupReport> {
    let mut reader = io.read(Side::Package, &control("COMPLETE"))?;
    let complete = decode_complete(&mut reader, limits)?;
    drop(reader);
    complete.verify(io.workspace_key(), limits)?;
    check_history(io, &complete.report, recovery, limits)?;
    verify_index(io, &complete, limits)?;
    let root = io.list(
        Side::Package,
        None,
        4,
        limits.max_staged_bytes.saturating_sub(CONTROL),
    )?;
    if root.len() != 4
        || !root.iter().all(|e| {
            matches!(
                (e.name.to_str(), e.kind),
                (Some("data"), StorageEntryKind::Directory)
                    | (
                        Some("INDEX" | "COMPLETE" | "ENGINE_MANIFEST"),
                        StorageEntryKind::File
                    )
            )
        })
    {
        return Err(corrupt());
    }
    Ok(complete.report)
}
#[cfg(unix)]
pub fn verify_backup(
    path: impl AsRef<std::path::Path>,
    recovery: Limits,
    limits: BackupLimits,
) -> Result<BackupReport> {
    inspect_backup(path, recovery, limits, |_, report| Ok(report))
}

#[cfg(unix)]
pub fn verify_backup_with_options(
    path: impl AsRef<std::path::Path>,
    options: &StoreOptions,
    limits: BackupLimits,
) -> Result<BackupReport> {
    options.validate()?;
    let mut io = NativeCopyIo::for_package(path.as_ref())?.with_key(options.workspace_key.clone());
    verify_package(&mut io, &options.limits, &limits)
}

#[cfg(unix)]
/// Inspects the recovered state of a verified package while its source guard is held.
pub fn inspect_backup<T>(
    path: impl AsRef<std::path::Path>,
    recovery: Limits,
    limits: BackupLimits,
    inspect: impl FnOnce(&ColdSource<NativeFs>, BackupReport) -> Result<T>,
) -> Result<T> {
    let options = StoreOptions {
        limits: recovery,
        ..StoreOptions::default()
    };
    inspect_backup_with_options(path, &options, limits, |source, report| {
        inspect(source, report)
    })
}

#[cfg(unix)]
pub fn inspect_backup_with_options<T>(
    path: impl AsRef<std::path::Path>,
    options: &StoreOptions,
    limits: BackupLimits,
    inspect: impl FnOnce(&mut ColdSource<NativeFs>, BackupReport) -> Result<T>,
) -> Result<T> {
    options.validate()?;
    let mut io = NativeCopyIo::for_package(path.as_ref())?.with_key(options.workspace_key.clone());
    let report = verify_package(&mut io, &options.limits, &limits)?;
    inspect(io.inspected_source()?, report)
}
