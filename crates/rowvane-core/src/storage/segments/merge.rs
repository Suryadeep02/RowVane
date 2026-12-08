use super::*;
use std::io::Read;

pub(super) struct SegmentMerge<R> {
    slots: Vec<(Option<SegmentEntry>, SegmentReader<R>)>,
    complete_coverage: bool,
    finished: bool,
}

impl<R: Read> SegmentMerge<R> {
    pub(super) fn open(
        mut readers: Vec<SegmentReader<R>>,
        complete_coverage: bool,
        limits: SegmentLimits,
    ) -> Result<Self> {
        if readers.len() > limits.max_merge_sources.min(MAX_MERGE_SOURCES) {
            return Err(size_limit());
        }
        if readers.iter().any(|reader| !reader.is_unread()) {
            return Err(Error::new(
                "INVALID_SEGMENT_SET",
                "merge requires unread segments",
            ));
        }
        readers.sort_unstable_by_key(|reader| reader.reference.identity.version());
        for pair in readers.windows(2) {
            let older = &pair[0].reference.identity;
            let newer = &pair[1].reference.identity;
            if !older.same_domain(newer) || older.version() == newer.version() {
                return Err(Error::new(
                    "INVALID_SEGMENT_SET",
                    "merge requires one key domain and unique segment identities",
                ));
            }
        }
        let workspace = limits.max_working_bytes / (readers.len() as u64 + 1);
        let mut slots = Vec::with_capacity(readers.len());
        for mut reader in readers {
            reader.limit_workspace(workspace);
            slots.push((reader.next_entry()?, reader));
        }
        Ok(Self {
            slots,
            complete_coverage,
            finished: false,
        })
    }

    fn pull(&mut self) -> Result<Option<SegmentEntry>> {
        while let Some(first) = self.slots.iter().position(|(head, _)| head.is_some()) {
            let mut lowest = first;
            for index in first + 1..self.slots.len() {
                if let Some(entry) = &self.slots[index].0
                    && entry.key < self.slots[lowest].0.as_ref().expect("known head").key
                {
                    lowest = index;
                }
            }
            let (head, reader) = &mut self.slots[lowest];
            let mut newest = head.take().expect("lowest head exists");
            *head = reader.next_entry()?;
            for (head, reader) in &mut self.slots[lowest + 1..] {
                if head.as_ref().is_some_and(|entry| entry.key == newest.key) {
                    newest = head.take().expect("matching head exists");
                    *head = reader.next_entry()?;
                }
            }
            if newest.row.is_some() || !self.complete_coverage {
                return Ok(Some(newest));
            }
        }
        Ok(None)
    }
}

impl<R: Read> Iterator for SegmentMerge<R> {
    type Item = Result<SegmentEntry>;

    /// The output stays private until the iterator reaches a successful end.
    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        match self.pull() {
            Ok(Some(entry)) => Some(Ok(entry)),
            terminal => {
                self.finished = true;
                terminal.transpose()
            }
        }
    }
}

#[cfg(test)]
pub(super) fn merge_segments<R: Read>(
    readers: Vec<SegmentReader<R>>,
    complete_coverage: bool,
    limits: SegmentLimits,
    mut emit: impl FnMut(SegmentEntry) -> Result<()>,
) -> Result<()> {
    for entry in SegmentMerge::open(readers, complete_coverage, limits)? {
        emit(entry?)?;
    }
    Ok(())
}
