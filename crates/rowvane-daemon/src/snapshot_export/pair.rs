use super::{
    Completion, MAX_EXPORT_BYTES, incomplete,
    verification::{FOOTER_LIMIT, Header, Row, Verification, parse},
};
use rowvane_core::Result;
use serde_json::Value as Json;
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

pub(super) struct Pair {
    reader: BufReader<File>,
    line: Vec<u8>,
    verification: Verification,
    manifest: Json,
    eof: bool,
}

impl Pair {
    pub(super) fn open(input: &Path) -> Result<Self> {
        let manifest_path = PathBuf::from({
            let mut path = input.as_os_str().to_os_string();
            path.push(".manifest.json");
            path
        });
        let manifest = open_input(&manifest_path)?;
        Self::from_files(open_input(input)?, manifest)
    }

    pub(super) fn from_files(data: File, completion: File) -> Result<Self> {
        check_input(&completion, FOOTER_LIMIT)?;
        check_input(&data, MAX_EXPORT_BYTES)?;
        let mut manifest = Vec::new();
        completion
            .take(FOOTER_LIMIT as u64 + 1)
            .read_to_end(&mut manifest)
            .map_err(|_| incomplete())?;
        let manifest = parse(&manifest, FOOTER_LIMIT)?;
        let mut reader = BufReader::new(data);
        let mut line = Vec::new();
        if !line_at_most(&mut reader, &mut line, MAX_EXPORT_BYTES)? {
            return Err(incomplete());
        }
        let header = parse(&line, MAX_EXPORT_BYTES)?;
        let verification = Verification::start(header, &line, MAX_EXPORT_BYTES)?;
        Ok(Self {
            reader,
            line,
            verification,
            manifest,
            eof: false,
        })
    }

    pub(super) fn header(&self) -> &Header {
        &self.verification.header
    }

    pub(super) fn next(&mut self) -> Result<Option<&Row>> {
        if !line_at_most(
            &mut self.reader,
            &mut self.line,
            MAX_EXPORT_BYTES - self.verification.bytes,
        )? {
            self.eof = true;
            return Ok(None);
        }
        let record = parse(&self.line, MAX_EXPORT_BYTES)?;
        Ok(Some(self.verification.record(record, &self.line)?))
    }

    pub(super) fn finish(self) -> Result<Completion> {
        if !self.eof {
            return Err(incomplete());
        }
        self.verification.finish(self.manifest)
    }
}

fn open_input(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| incomplete())
}

fn check_input(file: &File, limit: usize) -> Result<()> {
    let metadata = file.metadata().map_err(|_| incomplete())?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(incomplete());
    }
    Ok(())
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
