use super::{ReportCompletion, ReportMember, ReportRequest, ReportView};
use crate::{
    api::ReadCut,
    gateway::GatewayDirectory,
    snapshot_export::{
        Completion,
        pair::Pair,
        spool::open_at,
        verification::{FOOTER_LIMIT, parse},
    },
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    ffi::{CStr, CString},
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

mod csv;
pub(crate) use csv::convert_report_pair;

const COMPLETE: &CStr = c"complete.json";
const MAX_COMPLETION_BYTES: usize = 2 * FOOTER_LIMIT + 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchivedReport {
    kind: String,
    format_version: String,
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    reports: [ArchivedMember; 2],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchivedMember {
    file: String,
    completion: Value,
}

struct Member {
    name: CString,
    file: File,
    stamp: Stamp,
}

#[derive(PartialEq, Eq)]
struct Stamp {
    dev: u64,
    ino: u64,
    length: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Stamp {
    fn read(file: &File) -> Result<Self> {
        let metadata = file.metadata().map_err(|_| bad_bundle())?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(bad_bundle());
        }
        Ok(Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            length: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }
}

impl Member {
    fn open(directory: &File, name: &CStr) -> Result<Self> {
        let flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC;
        let file = open_at(directory, name, flags, 0).map_err(|_| bad_bundle())?;
        let stamp = Stamp::read(&file)?;
        Ok(Self {
            name: name.to_owned(),
            file,
            stamp,
        })
    }

    fn copy(&self) -> Result<File> {
        self.file.try_clone().map_err(|_| bad_bundle())
    }

    fn check(&self, directory: &File) -> Result<()> {
        let current = Self::open(directory, &self.name)?;
        if current.stamp != self.stamp || Stamp::read(&self.file)? != self.stamp {
            return Err(bad_bundle());
        }
        Ok(())
    }
}

pub(crate) fn verify_report_pair(input: &Path, request: Option<&Path>) -> Result<ReportCompletion> {
    let directory = GatewayDirectory::open(input).map_err(|_| bad_bundle())?;
    let (report, _) = consume_archive(input, &directory, request, |mut pair| {
        while pair.next()?.is_some() {}
        Ok((pair.finish()?, ()))
    })?;
    Ok(report)
}

fn consume_archive<T>(
    input: &Path,
    directory: &GatewayDirectory,
    request: Option<&Path>,
    mut consume: impl FnMut(Pair) -> Result<(Completion, T)>,
) -> Result<(ReportCompletion, [T; 2])> {
    let request = request.map(ReportRequest::read).transpose()?;
    let summary = Member::open(&directory.folder, COMPLETE)?;
    let mut bytes = Vec::new();
    summary
        .copy()?
        .take(MAX_COMPLETION_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| bad_bundle())?;
    let document = parse(&bytes, MAX_COMPLETION_BYTES).map_err(|_| bad_bundle())?;
    let archived: ArchivedReport = serde_json::from_value(document).map_err(|_| bad_bundle())?;
    if archived.kind != "complete"
        || archived.format_version != "1"
        || archived.published_commit.get() == 0
    {
        return Err(bad_bundle());
    }
    let [first, second] = &archived.reports;
    let [first_name, second_name] = [member_name(first)?, member_name(second)?];
    if first_name == second_name {
        return Err(bad_bundle());
    }
    let [first_manifest, second_manifest] = [manifest_name(first)?, manifest_name(second)?];
    let names = [
        COMPLETE,
        first_name.as_c_str(),
        first_manifest.as_c_str(),
        second_name.as_c_str(),
        second_manifest.as_c_str(),
    ];
    let expected: BTreeSet<_> = names
        .into_iter()
        .map(|name| name.to_bytes().to_owned())
        .collect();
    check_members(&directory.folder, &expected)?;
    let first_rows = Member::open(&directory.folder, &first_name)?;
    let first_footer = Member::open(&directory.folder, &first_manifest)?;
    let second_rows = Member::open(&directory.folder, &second_name)?;
    let second_footer = Member::open(&directory.folder, &second_manifest)?;
    let (first_done, first_output) = verify_member(
        &first_rows,
        &first_footer,
        first,
        &archived,
        request.as_ref().map(|r| &r.views[0]),
        &mut consume,
    )?;
    let (second_done, second_output) = verify_member(
        &second_rows,
        &second_footer,
        second,
        &archived,
        request.as_ref().map(|r| &r.views[1]),
        &mut consume,
    )?;
    check_members(&directory.folder, &expected)?;
    for member in [
        &summary,
        &first_rows,
        &first_footer,
        &second_rows,
        &second_footer,
    ] {
        member.check(&directory.folder)?;
    }
    verify_location(input, directory)?;
    Ok((
        ReportCompletion {
            kind: "complete",
            format_version: "1",
            cut: ReadCut {
                instance_id: archived.instance_id,
                run_id: archived.run_id,
                published_commit: archived.published_commit,
            },
            reports: [
                ReportMember {
                    file: first.file.clone(),
                    completion: first_done,
                },
                ReportMember {
                    file: second.file.clone(),
                    completion: second_done,
                },
            ],
        },
        [first_output, second_output],
    ))
}

fn verify_location(input: &Path, directory: &GatewayDirectory) -> Result<()> {
    directory.verify().map_err(|_| bad_bundle())?;
    if input.canonicalize().map_err(|_| bad_bundle())? != directory.path {
        return Err(bad_bundle());
    }
    Ok(())
}

fn member_name(member: &ArchivedMember) -> Result<CString> {
    let identity = Id::new(
        member.completion["view_id"]
            .as_str()
            .ok_or_else(bad_bundle)?,
    )
    .map_err(|_| bad_bundle())?;
    let filename = format!("{}.ndjson", identity.as_str());
    if member.file != filename {
        return Err(bad_bundle());
    }
    CString::new(filename).map_err(|_| bad_bundle())
}

fn manifest_name(member: &ArchivedMember) -> Result<CString> {
    CString::new(format!("{}.manifest.json", member.file)).map_err(|_| bad_bundle())
}

fn verify_member<T>(
    rows: &Member,
    footer: &Member,
    archived: &ArchivedMember,
    shared: &ArchivedReport,
    expected: Option<&ReportView>,
    consume: &mut impl FnMut(Pair) -> Result<(Completion, T)>,
) -> Result<(Completion, T)> {
    let pair = Pair::from_files(rows.copy()?, footer.copy()?)?;
    let cut = &pair.header().cut;
    if cut.instance_id != shared.instance_id
        || cut.run_id.as_deref() != Some(shared.run_id.as_str())
        || cut.published_commit != shared.published_commit
        || cut.write_lineage.is_some()
        || expected
            .is_some_and(|view| view.view_id != cut.view_id || view.generation != cut.generation)
    {
        return Err(mismatch());
    }
    let (completion, output) = consume(pair)?;
    if serde_json::to_value(&completion).map_err(|_| bad_bundle())? != archived.completion {
        return Err(mismatch());
    }
    Ok((completion, output))
}

fn check_members(directory: &File, expected: &BTreeSet<Vec<u8>>) -> Result<()> {
    let entries = directory_entries(directory).map_err(|_| bad_bundle())?;
    if &entries != expected {
        return Err(bad_bundle());
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn directory_entries(directory: &File) -> io::Result<BTreeSet<Vec<u8>>> {
    use std::{os::fd::IntoRawFd, ptr::NonNull};

    struct Reader(NonNull<libc::DIR>);
    impl Drop for Reader {
        fn drop(&mut self) {
            // SAFETY: this owns one open directory stream and closes it once.
            unsafe {
                libc::closedir(self.0.as_ptr());
            }
        }
    }

    let scan = open_at(
        directory,
        c".",
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        0,
    )?;
    let descriptor = scan.into_raw_fd();
    // SAFETY: descriptor owns an open directory. On success the stream takes ownership.
    let Some(reader) = NonNull::new(unsafe { libc::fdopendir(descriptor) }).map(Reader) else {
        let error = io::Error::last_os_error();
        // SAFETY: fdopendir failed, so the descriptor still belongs here.
        unsafe {
            libc::close(descriptor);
        }
        return Err(error);
    };
    let mut names = BTreeSet::new();
    loop {
        // SAFETY: the errno pointer belongs to this thread. The stream remains open.
        let entry = unsafe {
            #[cfg(target_os = "macos")]
            let errno = libc::__error();
            #[cfg(target_os = "linux")]
            let errno = libc::__errno_location();
            *errno = 0;
            let entry = libc::readdir(reader.0.as_ptr());
            if entry.is_null() && *errno != 0 {
                return Err(io::Error::from_raw_os_error(*errno));
            }
            entry
        };
        if entry.is_null() {
            return Ok(names);
        }
        // SAFETY: readdir returned a live entry with a terminated name until the next call.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
        if name != b"." && name != b".." && (!names.insert(name.to_owned()) || names.len() > 5) {
            return Err(io::Error::other("unexpected report directory entry"));
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn directory_entries(_: &File) -> io::Result<BTreeSet<Vec<u8>>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "native report verification is unavailable",
    ))
}

fn bad_bundle() -> Error {
    Error::new(
        "REPORT_BUNDLE_INPUT",
        "provide the complete five-file report directory",
    )
}

fn mismatch() -> Error {
    Error::new(
        "REPORT_BUNDLE_MISMATCH",
        "verified report members differ from the shared cut, manifest, or requested views",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink, path::PathBuf};

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn final_report_bundle_check_detects_a_retargeted_parent_alias() {
        let root = Scratch(std::env::temp_dir().join(crate::session::random_id().unwrap()));
        for directory in ["original/archive", "replacement/archive"] {
            fs::create_dir_all(root.0.join(directory)).unwrap();
        }
        let alias = root.0.join("alias");
        symlink(root.0.join("original"), &alias).unwrap();
        let input = alias.join("archive");
        let archive = GatewayDirectory::open(&input).unwrap();
        verify_location(&input, &archive).unwrap();
        fs::remove_file(&alias).unwrap();
        symlink(root.0.join("replacement"), &alias).unwrap();
        archive.verify().unwrap();
        assert_eq!(
            verify_location(&input, &archive).unwrap_err().code,
            "REPORT_BUNDLE_INPUT"
        );
    }
}
