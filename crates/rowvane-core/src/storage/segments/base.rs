use super::*;
use crate::{
    database::{Batch, BeforeImages, Mutation, NormalizedChange},
    durable::DurableState,
};
use std::cmp::Ordering;

fn delta_mismatch() -> Error {
    Error::new(
        "SEGMENT_DELTA_MISMATCH",
        "base segments differ from the staged transaction changes",
    )
}

fn change_entry(change: &NormalizedChange, memory: u64) -> Result<SegmentEntry> {
    let needed = crate::memory::value(&change.key)
        .saturating_add(change.after.as_ref().map_or(0, crate::memory::row));
    if needed > memory {
        return Err(memory_limit());
    }
    Ok(SegmentEntry {
        key: vec![change.key.clone()],
        row: change.after.clone(),
    })
}

fn overlay_changes<'a>(
    previous: impl Iterator<Item = Result<SegmentEntry>> + 'a,
    changes: &'a [NormalizedChange],
    memory: u64,
) -> impl Iterator<Item = Result<SegmentEntry>> + 'a {
    let mut previous = previous.peekable();
    let mut changes = changes.iter().peekable();
    std::iter::from_fn(move || {
        loop {
            match (previous.peek(), changes.peek()) {
                (Some(Err(_)), _) | (Some(_), None) => return previous.next(),
                (Some(Ok(row)), Some(change)) => match row.key[0].cmp(&change.key) {
                    Ordering::Less => return previous.next(),
                    Ordering::Equal => {
                        previous.next();
                    }
                    Ordering::Greater => {}
                },
                (None, Some(_)) => {}
                (None, None) => return None,
            }
            let change = changes.next().expect("pending change");
            if change.after.is_some() {
                return Some(change_entry(change, memory));
            }
        }
    })
}

impl SegmentRoot {
    pub(in crate::storage) fn rewrite_live(
        &self,
        fs: &mut impl StorageFs,
        input_key: Option<&crate::privacy::WorkspaceKey>,
        output_key: Option<&crate::privacy::WorkspaceKey>,
        options: &crate::storage::StoreOptions,
        memory: u64,
    ) -> Result<Self> {
        let root_limits = RootLimits::with_bytes(options.limits.max_live_segment_bytes);
        let mut input = SegmentLimits::default().with_key(input_key);
        input.max_working_bytes = input.max_working_bytes.min(memory / 2);
        let mut output = input.with_key(output_key);
        output.max_staged_disk_bytes = fs
            .available_space()?
            .saturating_sub(options.minimum_free_bytes);
        let mut added = Vec::new();
        for (index, reference) in self.references().iter().enumerate() {
            let mut identity = reference.identity.clone();
            if self.references()[..index]
                .iter()
                .any(|prior| prior.identity.same_domain(&identity))
            {
                continue;
            }
            identity.commit = self.cut;
            let start = added.len();
            let rows = self.merged_domain(fs, &identity, input)?;
            self.stage_domain(fs, identity.clone(), rows, output, root_limits, &mut added)?;
            let expected = self.merged_domain(fs, &identity, input)?;
            verify_domain(fs, added[start..].iter(), expected, output)?;
        }
        Self::from_checkpoint(self.instance().clone(), self.cut, added, root_limits)
    }

    pub(crate) fn validate_base_domains(
        &self,
        mut version: impl FnMut(&str) -> Result<u64>,
    ) -> Result<()> {
        for reference in self.references() {
            let identity = &reference.identity;
            if identity.key_column.is_some()
                || version(identity.relation.as_str())? != identity.schema_version
            {
                return Err(delta_mismatch());
            }
        }
        Ok(())
    }

    pub(in crate::storage) fn visit_base_rows(
        &self,
        fs: &mut impl StorageFs,
        table: &str,
        schema: &crate::Schema,
        schema_version: u64,
        limits: SegmentLimits,
        emit: &mut dyn FnMut(&crate::Row) -> Result<()>,
    ) -> Result<()> {
        let identity = SegmentIdentity {
            instance: self.instance().clone(),
            relation: Id::new(table)?,
            schema_version,
            key_column: None,
            commit: self.cut,
            ordinal: 0,
        };
        self.read_domain(fs, &identity, limits, |entry| {
            let row = entry.row.ok_or_else(delta_mismatch)?;
            schema.validate(&row)?;
            if entry.key.as_slice() != std::slice::from_ref(&row[schema.primary_key()]) {
                return Err(delta_mismatch());
            }
            emit(&row)
        })
    }

    pub(in crate::storage) fn load_base_before(
        &self,
        fs: &mut impl StorageFs,
        state: &DurableState,
        batch: &Batch,
        memory: u64,
        key: Option<&crate::privacy::WorkspaceKey>,
    ) -> Result<(BeforeImages, u64)> {
        if state.commit() != self.cut {
            return Err(delta_mismatch());
        }
        let mut needed = BeforeImages::new();
        let mut retained = 0_u64;
        let mut limits = SegmentLimits::default().with_key(key);
        limits.max_working_bytes = limits.max_working_bytes.min(memory / 2);
        let mut reserve = |bytes: u64| -> Result<()> {
            retained = retained
                .checked_add(bytes)
                .filter(|bytes| *bytes <= memory / 2)
                .ok_or_else(memory_limit)?;
            Ok(())
        };
        for operation in &batch.operations {
            let table = operation.table_id();
            if state.database().cold_row_count(table).is_none() {
                continue;
            }
            let schema = state.database().table_schema(table)?;
            let key = match operation {
                Mutation::Delete { key, .. } => key,
                Mutation::Insert { row, .. } | Mutation::Upsert { row, .. } => {
                    schema.validate(row)?;
                    &row[schema.primary_key()]
                }
            };
            if !needed.contains_key(table) {
                reserve(table.len() as u64 + 128)?;
                needed.insert(table.to_owned(), std::collections::BTreeMap::new());
            }
            let keys = needed.get_mut(table).expect("selected table");
            if !keys.contains_key(key) {
                reserve(crate::memory::value(key).saturating_add(96))?;
                keys.insert(key.clone(), None);
            }
        }
        for (table, keys) in &mut needed {
            let relation = Id::new(table)?;
            let identity = SegmentIdentity {
                instance: self.instance().clone(),
                schema_version: state.table_schema_version(&relation)?.get(),
                relation,
                key_column: None,
                commit: self.cut,
                ordinal: 0,
            };
            self.read_domain(fs, &identity, limits, |entry| {
                if let Some(slot) = keys.get_mut(&entry.key[0]) {
                    reserve(entry.row.as_ref().map_or(0, crate::memory::row))?;
                    *slot = entry.row;
                }
                Ok(())
            })?;
        }
        Ok((needed, retained))
    }

    pub(in crate::storage) fn stage_base_changes(
        &self,
        fs: &mut impl StorageFs,
        state: &DurableState,
        cut: u64,
        changes: &[NormalizedChange],
        limits: SegmentLimits,
        root_limits: RootLimits,
    ) -> Result<(Self, Vec<(u64, u32)>)> {
        if state.commit() != self.cut
            || self.cut.checked_add(1) != Some(cut)
            || changes
                .windows(2)
                .any(|pair| (&pair[0].table_id, &pair[0].key) >= (&pair[1].table_id, &pair[1].key))
        {
            return Err(delta_mismatch());
        }
        let mut replaced = Vec::new();
        let mut added = Vec::new();
        let mut retained_bytes = self.live_bytes();
        for table in changes.chunk_by(|left, right| left.table_id == right.table_id) {
            let relation = Id::new(&table[0].table_id)?;
            let identity = SegmentIdentity {
                instance: self.instance().clone(),
                schema_version: state.table_schema_version(&relation)?.get(),
                relation,
                key_column: None,
                commit: cut,
                ordinal: added.len() as u32,
            };
            let current = self
                .references()
                .iter()
                .filter(|reference| reference.identity.same_domain(&identity))
                .collect::<Vec<_>>();
            let mut workspace = limits;
            workspace.max_working_bytes /= 2;
            let maximum = root_limits
                .max_segments
                .min(256)
                .saturating_sub(self.references().len() - replaced.len());
            let compact = current.len() == MAX_MERGE_SOURCES
                || maximum <= added.len()
                || (!current.is_empty()
                    && root_limits.max_bytes.saturating_sub(retained_bytes) < limits.max_bytes);
            if compact {
                replaced.extend(current.iter().map(|reference| reference.identity.version()));
                retained_bytes -= current.iter().map(|reference| reference.bytes).sum::<u64>();
                let old = self.merged_domain(fs, &identity, workspace)?;
                let entries = overlay_changes(old, table, workspace.max_working_bytes);
                let available = RootLimits {
                    max_bytes: root_limits.max_bytes.saturating_sub(retained_bytes),
                    ..root_limits
                };
                self.stage_domain(fs, identity, entries, workspace, available, &mut added)?;
            } else {
                let available = RootLimits {
                    max_bytes: root_limits.max_bytes.saturating_sub(retained_bytes),
                    ..root_limits
                };
                self.stage_domain(
                    fs,
                    identity,
                    table
                        .iter()
                        .map(|change| change_entry(change, workspace.max_working_bytes)),
                    workspace,
                    available,
                    &mut added,
                )?;
            }
        }
        replaced.sort_unstable();
        let next = self.advance(cut, &replaced, added, root_limits)?;
        Ok((next, replaced))
    }

    fn stage_domain(
        &self,
        fs: &mut impl StorageFs,
        mut identity: SegmentIdentity,
        entries: impl Iterator<Item = Result<SegmentEntry>>,
        limits: SegmentLimits,
        root_limits: RootLimits,
        added: &mut Vec<SegmentReference>,
    ) -> Result<()> {
        let mut entries = entries.peekable();
        let mut chunks = 0;
        let mut available = root_limits
            .max_bytes
            .saturating_sub(added.iter().map(|reference| reference.bytes).sum::<u64>());
        let mut physical = limits.max_staged_disk_bytes.saturating_sub(
            added
                .iter()
                .map(|reference| limits.stored_bytes(reference.bytes))
                .sum::<u64>(),
        );
        while entries.peek().is_some() {
            if added.len() == root_limits.max_segments.min(256) || chunks == MAX_MERGE_SOURCES {
                return Err(size_limit());
            }
            if identity.commit == self.cut {
                let first = added
                    .last()
                    .map_or(0, |reference| reference.identity.ordinal + 1);
                identity.ordinal = self.replacement_ordinal(fs, first)?;
            } else {
                identity.ordinal = added.len() as u32;
                self.prepare_next_slot(fs, &identity)?;
            }
            let mut writing = limits;
            let overhead = limits.stored_bytes(physical).saturating_sub(physical);
            writing.max_bytes = writing
                .max_bytes
                .min(available)
                .min(physical.saturating_sub(overhead));
            let reference = stage_segment_chunk(fs, identity.clone(), &mut entries, writing, true)?;
            available -= reference.bytes;
            physical -= limits.stored_bytes(reference.bytes);
            added.push(reference);
            chunks += 1;
        }
        Ok(())
    }

    fn replacement_ordinal(&self, fs: &mut impl StorageFs, first: u32) -> Result<u32> {
        for ordinal in first..65_536 {
            if !fs.file_exists(StorageFile::Segment {
                commit: self.cut,
                ordinal,
            })? {
                return Ok(ordinal);
            }
        }
        Err(size_limit())
    }

    pub(in crate::storage) fn verify_base_changes(
        &self,
        fs: &mut impl StorageFs,
        state: &DurableState,
        next: &Self,
        changes: &[NormalizedChange],
        mut limits: SegmentLimits,
    ) -> Result<()> {
        if state.commit() != self.cut || self.cut.checked_add(1) != Some(next.cut) {
            return Err(delta_mismatch());
        }
        limits.max_working_bytes /= 2;
        let added = next
            .references()
            .partition_point(|reference| reference.identity.commit < next.cut);
        let (retained, added) = next.references().split_at(added);
        let mut added = added.iter().peekable();
        let removed = |reference: &SegmentReference| {
            retained
                .binary_search_by_key(&reference.identity.version(), |entry| {
                    entry.identity.version()
                })
                .is_err()
        };
        let mut accounted_removals = 0;
        for table in changes.chunk_by(|left, right| left.table_id == right.table_id) {
            let relation = Id::new(&table[0].table_id)?;
            let identity = SegmentIdentity {
                instance: self.instance().clone(),
                schema_version: state.table_schema_version(&relation)?.get(),
                relation,
                key_column: None,
                commit: next.cut,
                ordinal: 0,
            };
            let replaced = self
                .references()
                .iter()
                .filter(|reference| reference.identity.same_domain(&identity) && removed(reference))
                .count();
            accounted_removals += replaced;
            let files = std::iter::from_fn(|| {
                added.next_if(|reference| identity.same_domain(&reference.identity))
            });
            if replaced == 0 {
                let expected = table
                    .iter()
                    .map(|change| change_entry(change, limits.max_working_bytes));
                verify_domain(fs, files, expected, limits)?;
            } else {
                let prior = self.merged_domain(fs, &identity, limits)?;
                let expected = overlay_changes(prior, table, limits.max_working_bytes);
                verify_domain(fs, files, expected, limits)?;
            }
        }
        if added.next().is_some() || accounted_removals != self.references().len() - retained.len()
        {
            return Err(delta_mismatch());
        }
        Ok(())
    }
}

fn verify_domain<'a>(
    fs: &mut impl StorageFs,
    files: impl Iterator<Item = &'a SegmentReference>,
    mut expected: impl Iterator<Item = Result<SegmentEntry>>,
    limits: SegmentLimits,
) -> Result<()> {
    for reference in files {
        if reference.entries == 0 {
            return Err(delta_mismatch());
        }
        let mut reader = root::open_reference(fs, reference, limits)?;
        while let Some(entry) = reader.next_entry()? {
            if expected.next().transpose()?.as_ref() != Some(&entry) {
                return Err(delta_mismatch());
            }
        }
    }
    if expected.next().transpose()?.is_some() {
        return Err(delta_mismatch());
    }
    Ok(())
}
