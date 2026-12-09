use super::{
    Encoding, MAX_TRANSACTION_BYTES, Manifest,
    progress::{Confirmed, Position, Progress, ProgressFile},
    reconcile, records,
    records::Records,
};
use rowvane_core::{
    Error, Result, Value,
    durable::{DecimalU64, MAX_SOURCE_KEYS, SourceBatch, SourceChange, SourceReceipt},
};
use std::{collections::BTreeSet, iter::Copied, slice::Iter};

pub(super) struct Transactions<'a> {
    manifest: &'a Manifest,
    records: Records<'a>,
    sizes: Option<Copied<Iter<'a, usize>>>,
    base: u64,
    offset: u64,
    snapshot_keys: Option<BTreeSet<Value>>,
}

pub(super) struct Batch {
    pub(super) start_line: usize,
    pub(super) start_byte: usize,
    pub(super) request: SourceBatch,
    pub(super) position: Position,
}

impl<'a> Transactions<'a> {
    pub(super) fn new(manifest: &'a Manifest, records: Records<'a>) -> Self {
        Self::after(manifest, records, 0)
    }

    pub(super) fn after(manifest: &'a Manifest, records: Records<'a>, base: u64) -> Self {
        Self {
            manifest,
            records,
            sizes: manifest
                .transaction_rows
                .as_ref()
                .map(|sizes| sizes.iter().copied()),
            base,
            offset: base,
            snapshot_keys: None,
        }
    }

    pub(super) fn check_snapshot_keys(mut self) -> Self {
        self.snapshot_keys = (self.manifest.format == Encoding::CsvSnapshot).then(BTreeSet::new);
        self
    }

    pub(super) fn next(&mut self, confirmed: Option<&Confirmed>) -> Result<Option<Batch>> {
        let resume = confirmed.map_or(self.base, |confirmed| confirmed.position.offset.get());
        if resume < self.base {
            return Err(reconcile());
        }
        while let Some(size) = self
            .sizes
            .as_mut()
            .map_or_else(|| (!self.records.done()).then_some(1), Iterator::next)
        {
            self.offset = self.offset.checked_add(1).ok_or_else(reconcile)?;
            let start_byte = self.records.byte;
            let start_line = self.records.line;
            let mut events = Vec::new();
            for _ in 0..size {
                let line = self.records.line;
                let byte = self.records.byte;
                let text = self
                    .records
                    .next()?
                    .ok_or_else(|| records::invalid(line, byte, "incomplete transaction"))?;
                if self.records.byte - start_byte > MAX_TRANSACTION_BYTES {
                    return Err(records::invalid(
                        line,
                        byte,
                        "transaction exceeds the byte limit",
                    ));
                }
                if self.offset > resume {
                    let event = self
                        .records
                        .event(text, self.manifest.mode)
                        .map_err(|error| records::invalid(line, byte, &error.message))?;
                    if let Some(keys) = &mut self.snapshot_keys
                        && let SourceChange::Upsert { row } = &event.change
                    {
                        if keys.len() >= MAX_SOURCE_KEYS {
                            return Err(records::invalid(
                                line,
                                byte,
                                "snapshot exceeds the source key limit",
                            ));
                        }
                        if !keys.insert(row[self.records.primary_key()].clone()) {
                            return Err(records::invalid(line, byte, "duplicate snapshot key"));
                        }
                    }
                    events.push(event);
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
    if stage_pending(progress, position)? {
        file.save(progress)?;
    }
    Ok(())
}

pub(super) fn stage_pending(progress: &mut Progress, position: &Position) -> Result<bool> {
    if let Some(existing) = &progress.pending {
        if existing != position {
            return Err(reconcile());
        }
        return Ok(false);
    }
    progress.pending = Some(position.clone());
    Ok(true)
}

pub(super) fn confirm(
    file: &ProgressFile,
    progress: &mut Progress,
    position: Position,
    receipt: SourceReceipt,
) -> Result<()> {
    confirm_position(progress, position, receipt)?;
    file.save(progress)
}

pub(super) fn confirm_position(
    progress: &mut Progress,
    position: Position,
    receipt: SourceReceipt,
) -> Result<()> {
    if receipt.offset != position.offset {
        return Err(reconcile());
    }
    progress.pending = None;
    progress.confirmed = Some(Confirmed { position, receipt });
    Ok(())
}

pub(super) fn at_record(error: Error, line: usize, byte: usize) -> Error {
    Error::new(
        &error.code,
        format!("line {line}, byte {byte}: {}", error.message),
    )
}
