use super::{
    MAX_TRANSACTION_BYTES, Manifest,
    progress::{Confirmed, Position, Progress, ProgressFile},
    reconcile, records,
    records::Records,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, SourceBatch, SourceReceipt},
};
use std::{iter::Copied, slice::Iter};

pub(super) struct Transactions<'a> {
    manifest: &'a Manifest,
    records: Records<'a>,
    sizes: Option<Copied<Iter<'a, usize>>>,
    offset: u64,
}

pub(super) struct Batch {
    pub(super) start_line: usize,
    pub(super) start_byte: usize,
    pub(super) request: SourceBatch,
    pub(super) position: Position,
}

impl<'a> Transactions<'a> {
    pub(super) fn new(manifest: &'a Manifest, records: Records<'a>) -> Self {
        Self {
            manifest,
            records,
            sizes: manifest
                .transaction_rows
                .as_ref()
                .map(|sizes| sizes.iter().copied()),
            offset: 0,
        }
    }

    pub(super) fn next(&mut self, confirmed: Option<&Confirmed>) -> Result<Option<Batch>> {
        let resume = confirmed.map_or(0, |confirmed| confirmed.position.offset.get());
        while let Some(size) = self
            .sizes
            .as_mut()
            .map_or_else(|| (!self.records.done()).then_some(1), Iterator::next)
        {
            self.offset += 1;
            let start_byte = self.records.byte;
            let start_line = self.records.line;
            let mut events = Vec::new();
            for _ in 0..size {
                let line = self.records.line;
                let byte = self.records.byte;
                let text = self
                    .records
                    .next()
                    .ok_or_else(|| records::invalid(line, byte, "incomplete transaction"))?;
                if self.records.byte - start_byte > MAX_TRANSACTION_BYTES {
                    return Err(records::invalid(
                        line,
                        byte,
                        "transaction exceeds the byte limit",
                    ));
                }
                if self.offset > resume {
                    events.push(self.records.event(text, self.manifest.mode).map_err(|_| {
                        records::invalid(line, byte, "invalid operation, revision or typed row")
                    })?);
                }
            }
            if self.offset <= resume {
                if self.offset == resume
                    && confirmed.is_none_or(|confirmed| {
                        confirmed.position.next_byte != self.records.byte
                            || confirmed.position.next_line != self.records.line
                    })
                {
                    return Err(reconcile());
                }
                continue;
            }
            let request = SourceBatch {
                schema_version: self.manifest.schema_version,
                source_id: self.manifest.source_id.clone(),
                epoch: self.manifest.epoch,
                partition: self.manifest.partition,
                offset: DecimalU64::new(self.offset),
                events,
            };
            let position = Position {
                offset: request.offset,
                next_byte: self.records.byte,
                next_line: self.records.line,
                request_sha256: request.fingerprint()?,
            };
            return Ok(Some(Batch {
                start_line,
                start_byte,
                request,
                position,
            }));
        }
        if self.offset < resume {
            return Err(reconcile());
        }
        if !self.records.done() {
            return Err(records::invalid(
                self.records.line,
                self.records.byte,
                "record outside declared transactions",
            ));
        }
        Ok(None)
    }
}

pub(super) fn stage(
    file: &ProgressFile,
    progress: &mut Progress,
    position: &Position,
) -> Result<()> {
    if let Some(existing) = &progress.pending {
        if existing != position {
            return Err(reconcile());
        }
    } else {
        progress.pending = Some(position.clone());
        file.save(progress)?;
    }
    Ok(())
}

pub(super) fn confirm(
    file: &ProgressFile,
    progress: &mut Progress,
    position: Position,
    receipt: SourceReceipt,
) -> Result<()> {
    if receipt.offset != position.offset {
        return Err(reconcile());
    }
    progress.pending = None;
    progress.confirmed = Some(Confirmed { position, receipt });
    file.save(progress)
}

pub(super) fn at_record(error: Error, line: usize, byte: usize) -> Error {
    Error::new(
        &error.code,
        format!("line {line}, byte {byte}: {}", error.message),
    )
}
