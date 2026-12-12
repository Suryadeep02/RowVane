use super::*;
use crate::{Result, Value, durable::Id};
use sha2::{Digest, Sha256};
use std::io::{self, Cursor, Read};

use crate::storage::{StorageDir, StorageFile, StorageFs};
use crate::storage_model::ModelFs;

fn identity(commit: u64) -> SegmentIdentity {
    SegmentIdentity {
        instance: Id::new("88000000-0000-4000-8000-000000000001").unwrap(),
        relation: Id::new("88000000-0000-4000-8000-000000000002").unwrap(),
        schema_version: 1,
        key_column: None,
        commit,
        ordinal: 0,
    }
}

#[test]
fn encrypted_segments_never_stage_the_fixture_in_plaintext() {
    use crate::privacy::WorkspaceKey;
    let key = WorkspaceKey::generate().unwrap();
    let limits = SegmentLimits::default().with_key(Some(&key));
    let mut disk = ModelFs::new();
    disk.prepare_root().unwrap();
    disk.create_dir(StorageDir::Segments).unwrap();
    let marker = "encrypted segment fixture row";
    let segment =
        stage_segment(&mut disk, identity(1), [Ok(entry(1, Some(marker)))], limits).unwrap();
    for bytes in disk.files().values() {
        assert!(
            !bytes
                .windows(marker.len())
                .any(|part| part == marker.as_bytes())
        );
    }
    let root = SegmentRoot::empty(identity(1).instance.clone())
        .advance(1, &[], [segment], RootLimits::default())
        .unwrap();
    let mut rows = Vec::new();
    root.read_domain(&mut disk, &identity(1), limits, |row| {
        rows.push(row);
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, [entry(1, Some(marker))]);
    let wrong = WorkspaceKey::generate().unwrap();
    assert!(
        root.read_domain(
            &mut disk,
            &identity(1),
            limits.with_key(Some(&wrong)),
            |_| Ok(())
        )
        .is_err()
    );
}

fn entry(key: i64, value: Option<&str>) -> SegmentEntry {
    SegmentEntry {
        key: vec![Value::Int64(Some(key))],
        row: value.map(|value| vec![Value::Int64(Some(key)), Value::Text(Some(value.into()))]),
    }
}

fn encode(commit: u64, entries: &[SegmentEntry]) -> (SegmentReference, Vec<u8>) {
    let mut bytes = Vec::new();
    let reference = write_segment(
        &mut bytes,
        identity(commit),
        entries.iter().cloned().map(Ok),
        SegmentLimits::default(),
    )
    .unwrap();
    (reference, bytes)
}

fn decode(mut reader: SegmentReader<impl Read>) -> Result<Vec<SegmentEntry>> {
    let mut entries = Vec::new();
    while let Some(entry) = reader.next_entry()? {
        entries.push(entry);
    }
    Ok(entries)
}

#[test]
fn immutable_segment_validates_identity_order_and_the_complete_integrity_reference() {
    let input = [
        entry(-1, Some("first")),
        entry(0, None),
        entry(23, Some("last")),
    ];
    let (reference, bytes) = encode(8, &input);
    assert_eq!(reference.identity, identity(8));
    assert_eq!(reference.entries, 3);
    assert_eq!(reference.bytes, bytes.len() as u64);
    assert_eq!(&bytes[..8], b"RVNSEG01");
    assert_eq!(bytes.len(), 378);
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        "22248bc91e49d8da45338cd3ac288cb118f036012db666ba3b05795a81fe767e"
    );
    let read = |bytes: &[u8], reference: &SegmentReference| {
        decode(SegmentReader::open(
            Cursor::new(bytes),
            reference.clone(),
            SegmentLimits::default(),
        )?)
    };
    assert_eq!(read(&bytes, &reference).unwrap(), input);
    for end in 0..bytes.len() {
        assert!(
            read(&bytes[..end], &reference).is_err(),
            "truncation at {end}"
        );
    }
    for position in 0..bytes.len() {
        let mut corrupt = bytes.clone();
        corrupt[position] ^= 0x01;
        assert!(
            read(&corrupt, &reference).is_err(),
            "damaged byte {position}"
        );
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(read(&extra, &reference).is_err());
    let mut wrong_commit = reference.clone();
    wrong_commit.identity.commit = 9;
    assert!(read(&bytes, &wrong_commit).is_err());
    let mut wrong_hash = reference.clone();
    wrong_hash.sha256[0] ^= 1;
    assert!(read(&bytes, &wrong_hash).is_err());
}

#[test]
fn reader_checks_the_record_ceiling_before_reading_its_body() {
    struct HeaderOnly(Cursor<Vec<u8>>);
    impl Read for HeaderOnly {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            assert!(
                self.0.position() + buffer.len() as u64 <= 80,
                "over-limit record body was read"
            );
            self.0.read(buffer)
        }
    }
    let (reference, bytes) = encode(8, &[entry(1, Some("a"))]);
    let bounds = SegmentLimits {
        max_record_bytes: 1,
        ..SegmentLimits::default()
    };
    let mut reader =
        SegmentReader::open(HeaderOnly(Cursor::new(bytes)), reference, bounds).unwrap();
    assert_eq!(reader.next_entry().unwrap_err().code, "SEGMENT_LIMIT");
    assert_eq!(reader.next_entry().unwrap_err().code, "CORRUPT_SEGMENT");
}

#[test]
fn segment_writer_checks_sort_order_and_stops_at_the_canonical_byte_budget() {
    for rows in [
        [entry(2, None), entry(1, Some("descending"))],
        [entry(1, None), entry(1, Some("duplicate"))],
    ] {
        let error = write_segment(
            io::sink(),
            identity(8),
            rows.into_iter().map(Ok),
            SegmentLimits::default(),
        )
        .unwrap_err();
        assert_eq!(error.code, "INVALID_SEGMENT_ORDER");
    }
    let input = [entry(1, Some("a")), entry(2, Some("b"))];
    let (reference, _) = encode(8, &input);
    let budget = SegmentLimits {
        max_bytes: reference.bytes - 1,
        ..SegmentLimits::default()
    };
    let mut written = Vec::new();
    let error =
        write_segment(&mut written, identity(8), input.into_iter().map(Ok), budget).unwrap_err();
    assert_eq!(error.code, "SEGMENT_LIMIT");
    assert!(written.len() as u64 <= budget.max_bytes);
}

#[test]
fn segment_writer_charges_owned_capacity_before_retaining_a_key() {
    let limits = SegmentLimits {
        max_working_bytes: 4_096,
        ..SegmentLimits::default()
    };
    let mut key = Vec::with_capacity(131_072);
    key.push(Value::Int64(Some(1)));
    let row = SegmentEntry { key, row: None };
    let entries = std::iter::once(Ok(row)).chain(std::iter::once_with(|| {
        panic!("oversized key was retained")
    }));
    let error = write_segment(io::sink(), identity(8), entries, limits).unwrap_err();
    assert_eq!(error.code, "MEMORY_LIMIT");
}

#[test]
fn bounded_merge_prefers_newest_rows_and_hides_tombstones_only_for_complete_coverage() {
    let (old, old_bytes) = encode(
        9,
        &[
            entry(1, Some("v1")),
            entry(2, Some("older")),
            entry(3, Some("once")),
        ],
    );
    let (new, new_bytes) = encode(
        10,
        &[
            entry(1, Some("v2")),
            entry(3, None),
            entry(4, Some("added")),
        ],
    );
    for complete in [false, true] {
        let limits = SegmentLimits::default();
        let open =
            |bytes, reference| SegmentReader::open(Cursor::new(bytes), reference, limits).unwrap();
        let sources = vec![
            open(old_bytes.clone(), old.clone()),
            open(new_bytes.clone(), new.clone()),
        ];
        let mut merged = Vec::new();
        merge_segments(sources, complete, limits, |entry| {
            merged.push(entry);
            Ok(())
        })
        .unwrap();
        let mut wanted = vec![entry(1, Some("v2")), entry(2, Some("older"))];
        if !complete {
            wanted.push(entry(3, None));
        }
        wanted.push(entry(4, Some("added")));
        assert_eq!(merged, wanted);
    }
    let limits = SegmentLimits {
        max_merge_sources: 1,
        ..SegmentLimits::default()
    };
    let sources = vec![
        SegmentReader::open(Cursor::new(old_bytes), old, limits).unwrap(),
        SegmentReader::open(Cursor::new(new_bytes), new, limits).unwrap(),
    ];
    let error = merge_segments(sources, true, limits, |_| {
        panic!("over-limit merge exposed output")
    })
    .unwrap_err();
    assert_eq!(error.code, "SEGMENT_LIMIT");
}

#[test]
fn staged_segment_is_named_only_after_its_bytes_are_durable() {
    let prepare = || {
        let mut disk = ModelFs::new();
        disk.prepare_root().unwrap();
        disk.sync_parent().unwrap();
        disk.create_dir(StorageDir::Segments).unwrap();
        disk.sync_dir(StorageDir::Root).unwrap();
        disk
    };
    let rows = || [Ok(entry(1, Some("saved"))), Ok(entry(2, None))];
    let limits = SegmentLimits::default();
    let file = StorageFile::Segment {
        commit: 8,
        ordinal: 0,
    };
    let mut retry = prepare();
    let invalid = [Ok(entry(2, None)), Ok(entry(1, None))];
    assert_eq!(
        stage_segment(&mut retry, identity(8), invalid, limits)
            .unwrap_err()
            .code,
        "INVALID_SEGMENT_ORDER"
    );
    stage_segment(&mut retry, identity(8), rows(), limits).unwrap();
    let mut baseline = prepare();
    let start = baseline.trace().len();
    let reference = stage_segment(&mut baseline, identity(8), rows(), limits).unwrap();
    let trace = baseline.trace()[start..].to_vec();
    let synced_file = trace
        .iter()
        .position(|step| step.starts_with("after:sync:segments/"))
        .unwrap();
    let renamed = trace
        .iter()
        .position(|step| step.starts_with("before:rename:"))
        .unwrap();
    let synced_name = trace
        .iter()
        .position(|step| step == "after:sync-dir:Segments")
        .unwrap();
    assert!(synced_file < renamed && renamed < synced_name);
    baseline.crash();
    assert_eq!(
        decode(
            SegmentReader::open(
                baseline.open_readonly(file).unwrap(),
                reference.clone(),
                limits
            )
            .unwrap()
        )
        .unwrap(),
        [entry(1, Some("saved")), entry(2, None)]
    );
    assert!(stage_segment(&mut baseline, identity(8), rows(), limits).is_err());
    assert_eq!(
        decode(
            SegmentReader::open(
                baseline.open_readonly(file).unwrap(),
                reference.clone(),
                limits
            )
            .unwrap()
        )
        .unwrap()
        .len(),
        2
    );

    for (cut, operation) in trace.iter().enumerate() {
        let mut disk = prepare();
        disk.fail_at(disk.trace().len() + cut);
        let outcome = stage_segment(&mut disk, identity(8), rows(), limits);
        assert!(outcome.is_err(), "undetected I/O error at {operation}");
        disk.crash();
        if disk.file_exists(file).unwrap() {
            let input = disk.open_readonly(file).unwrap();
            let recovered =
                decode(SegmentReader::open(input, reference.clone(), limits).unwrap()).unwrap();
            assert_eq!(recovered, [entry(1, Some("saved")), entry(2, None)]);
        }
    }
}

#[test]
fn merge_refuses_a_partly_consumed_segment_before_yielding_rows() {
    let (reference, bytes) = encode(3, &[entry(1, Some("first")), entry(2, Some("next"))]);
    let limits = SegmentLimits::default();
    let mut reader = SegmentReader::open(Cursor::new(bytes), reference, limits).unwrap();
    assert!(reader.next_entry().unwrap().is_some());
    let error =
        merge_segments(vec![reader], true, limits, |_| panic!("unexpected output")).unwrap_err();
    assert_eq!(error.code, "INVALID_SEGMENT_SET");
}

#[test]
fn root_replacement_keeps_the_previous_cut_and_refuses_missing_committed_segments() {
    let mut disk = ModelFs::new();
    disk.prepare_root().unwrap();
    disk.sync_parent().unwrap();
    disk.create_dir(StorageDir::Segments).unwrap();
    disk.sync_dir(StorageDir::Root).unwrap();
    let limits = SegmentLimits::default();
    let instance = identity(1).instance;
    let empty = SegmentRoot::empty(instance);
    let first = stage_segment(&mut disk, identity(1), [Ok(entry(1, Some("old")))], limits).unwrap();
    let committed = empty
        .advance(1, &[], [first.clone()], RootLimits::default())
        .unwrap();
    let pinned = committed.clone();
    let next = stage_segment(
        &mut disk,
        identity(2),
        [Ok(entry(1, Some("replaced")))],
        limits,
    )
    .unwrap();
    let replaced = committed
        .advance(2, &[(1, 0)], [next.clone()], RootLimits::default())
        .unwrap();
    assert!(empty.references().is_empty());
    assert_eq!(pinned.references(), &[first]);
    assert_eq!(replaced.references(), std::slice::from_ref(&next));
    let encoded = replaced.encode_checkpoint(1_048_576).unwrap();
    let restored = SegmentRoot::decode_checkpoint(
        &encoded,
        replaced.instance(),
        2,
        RootLimits::default(),
        1_048_576,
    )
    .unwrap();
    assert_eq!(restored.digest().unwrap(), replaced.digest().unwrap());
    assert_eq!(restored.references(), replaced.references());
    assert!(
        SegmentRoot::decode_checkpoint(
            &encoded,
            replaced.instance(),
            1,
            RootLimits::default(),
            1_048_576
        )
        .is_err()
    );
    let mut wrong = serde_json::from_slice::<serde_json::Value>(&encoded).unwrap();
    wrong["segments"][0]["commit"] = serde_json::json!("3");
    let wrong = crate::canonical::encode(&wrong).unwrap();
    assert!(
        SegmentRoot::decode_checkpoint(
            &wrong,
            replaced.instance(),
            2,
            RootLimits::default(),
            1_048_576
        )
        .is_err()
    );
    pinned.verify(&mut disk, limits).unwrap();
    replaced.verify(&mut disk, limits).unwrap();
    disk.remove_file(StorageFile::Segment {
        commit: 2,
        ordinal: 0,
    })
    .unwrap();
    assert_eq!(
        replaced.verify(&mut disk, limits).unwrap_err().code,
        "MISSING_REFERENCED_FILE"
    );
    pinned.verify(&mut disk, limits).unwrap();

    assert_eq!(
        committed
            .advance(3, &[], [next.clone()], RootLimits::default())
            .unwrap_err()
            .code,
        "INVALID_SEGMENT_ROOT"
    );
    assert_eq!(
        committed
            .advance(2, &[(1, 7)], [next.clone()], RootLimits::default())
            .unwrap_err()
            .code,
        "INVALID_SEGMENT_ROOT"
    );
    let bound = RootLimits {
        max_segments: 1,
        ..RootLimits::default()
    };
    assert_eq!(
        committed.advance(2, &[], [next], bound).unwrap_err().code,
        "SEGMENT_LIMIT"
    );
}

#[test]
fn compaction_cannot_move_an_old_subset_ahead_of_newer_rows_in_the_same_domain() {
    let (older, _) = encode(1, &[entry(1, Some("old"))]);
    let (newer, _) = encode(2, &[entry(1, Some("current"))]);
    let (compacted, _) = encode(3, &[entry(1, Some("old"))]);
    let limits = RootLimits::default();
    let empty = SegmentRoot::empty(older.identity.instance.clone());
    let first = empty.advance(1, &[], [older], limits).unwrap();
    let current = first.advance(2, &[], [newer], limits).unwrap();
    assert_eq!(
        current
            .advance(3, &[(1, 0)], [compacted], limits)
            .unwrap_err()
            .code,
        "INVALID_SEGMENT_ROOT"
    );
}

#[test]
fn one_journal_frame_binds_the_transition_and_the_synchronized_segment_root() {
    use crate::{
        DataType, Identifier,
        database::Mutation,
        durable::*,
        journal::{Frame, FrameContext, JournalWriter},
        limits::Limits,
    };

    let mut disk = ModelFs::new();
    disk.prepare_root().unwrap();
    disk.sync_parent().unwrap();
    for dir in [StorageDir::Segments, StorageDir::Wal] {
        disk.create_dir(dir).unwrap();
    }
    disk.sync_dir(StorageDir::Root).unwrap();
    let mut state = DurableState::new(Limits::default());
    let identity = identity(3);
    let producer = Id::new("88000000-0000-4000-8000-000000000003").unwrap();
    let key_id = Id::new("88000000-0000-4000-8000-000000000004").unwrap();
    let value_id = Id::new("88000000-0000-4000-8000-000000000005").unwrap();
    let column = |column_id, name, data_type| StoredColumn {
        column_id,
        name: Identifier::new(name, false).unwrap(),
        data_type,
        nullable: false,
    };
    let DurablePreparation::Pending(table) = state
        .prepare_table(
            identity.relation.clone(),
            TableDefinition {
                name: Identifier::new("facts", false).unwrap(),
                primary_key_column_id: key_id.clone(),
                columns: vec![
                    column(key_id, "id", DataType::Int64),
                    column(value_id, "label", DataType::Text),
                ],
            },
        )
        .unwrap()
    else {
        panic!("new table should stage")
    };
    state.publish(*table).unwrap();
    let DurablePreparation::Pending(registration) = state
        .prepare_producer(
            producer.clone(),
            RegistrationDefinition {
                label: "fixture writer".into(),
            },
        )
        .unwrap()
    else {
        panic!("new producer should stage")
    };
    state.publish(*registration).unwrap();
    let changed = entry(1, Some("first"));
    let request = Request {
        expected_commit: Some(DecimalU64::new(2)),
        schema_versions: Default::default(),
        operations: vec![Mutation::Insert {
            table_id: identity.relation.as_str().to_owned(),
            row: changed.row.clone().unwrap(),
        }],
    };
    let DurablePreparation::Pending(candidate) =
        state.prepare_submit(&producer, 1, request).unwrap()
    else {
        panic!("new data request should stage")
    };
    let payload = encode_transition(candidate.transition()).unwrap();
    let instance = super::super::recover::instance_bytes(&identity.instance);
    let limits = SegmentLimits::default();
    let root_limits = RootLimits::default();
    let before = SegmentRoot::empty(identity.instance.clone())
        .advance(1, &[], [], root_limits)
        .unwrap()
        .advance(2, &[], [], root_limits)
        .unwrap();
    let (intended, replaced) = before
        .stage_base_changes(
            &mut disk,
            &state,
            3,
            candidate.changes(),
            limits,
            root_limits,
        )
        .unwrap();
    let frame = Frame {
        kind: candidate.transition().kind(),
        instance,
        generation: 1,
        commit: 3,
        previous_commit: 2,
        payload,
    };
    let bound = bind_commit(
        frame,
        &intended,
        &replaced,
        intended.references(),
        1_048_576,
        4_194_304,
    )
    .unwrap();
    assert_eq!(
        decode_transition(&bound).unwrap_err().code,
        "UNSUPPORTED_PAYLOAD_VERSION"
    );
    let wal = StorageFile::Wal(1);
    let context = FrameContext {
        instance,
        generation: 1,
        next_commit: 3,
    };
    let mut writer =
        JournalWriter::new(disk.create_file(wal).unwrap(), context, 1_048_576).unwrap();
    writer.append_sync(&bound).unwrap();
    disk.sync_dir(StorageDir::Wal).unwrap();
    drop(writer);
    disk.crash();

    let mut input = disk.open_readonly(wal).unwrap();
    let scan = crate::journal::scan_journal(&mut input, context, |frame| {
        let (operation, recovered) =
            recover_commit(frame, &before, &mut disk, limits, root_limits, 4_194_304)?;
        assert_eq!(&operation, candidate.transition());
        assert_eq!(recovered.references(), intended.references());
        before.verify_base_changes(&mut disk, &state, &recovered, candidate.changes(), limits)?;
        Ok(())
    })
    .unwrap();
    assert_eq!(scan.last_commit, 3);
    disk.remove_file(StorageFile::Segment {
        commit: 3,
        ordinal: 0,
    })
    .unwrap();
    assert_eq!(
        recover_commit(&bound, &before, &mut disk, limits, root_limits, 4_194_304)
            .unwrap_err()
            .code,
        "MISSING_REFERENCED_FILE"
    );
}

#[test]
fn a_pinned_root_merges_only_its_own_domain_and_keeps_a_newer_tombstone_private() {
    let mut disk = ModelFs::new();
    disk.prepare_root().unwrap();
    disk.sync_parent().unwrap();
    disk.create_dir(StorageDir::Segments).unwrap();
    disk.sync_dir(StorageDir::Root).unwrap();
    let limits = SegmentLimits::default();
    let root_limits = RootLimits::default();
    let base = identity(1);
    let old = stage_segment(
        &mut disk,
        base.clone(),
        [Ok(entry(1, Some("old"))), Ok(entry(2, Some("deleted")))],
        limits,
    )
    .unwrap();
    let original = SegmentRoot::empty(base.instance.clone())
        .advance(1, &[], [old], root_limits)
        .unwrap();
    let new = stage_segment(
        &mut disk,
        identity(2),
        [Ok(entry(1, Some("new"))), Ok(entry(2, None))],
        limits,
    )
    .unwrap();
    let mut unrelated = identity(2);
    unrelated.ordinal = 1;
    unrelated.relation = Id::new("88000000-0000-4000-8000-000000000006").unwrap();
    let other = stage_segment(
        &mut disk,
        unrelated,
        [Ok(entry(1, Some("outside")))],
        limits,
    )
    .unwrap();
    let current = original.advance(2, &[], [new, other], root_limits).unwrap();
    let read = |disk: &mut ModelFs, root: &SegmentRoot| {
        let mut rows = Vec::new();
        root.read_domain(disk, &base, limits, |entry| {
            rows.push(entry);
            Ok(())
        })
        .unwrap();
        rows
    };
    assert_eq!(
        read(&mut disk, &original),
        [entry(1, Some("old")), entry(2, Some("deleted"))]
    );
    assert_eq!(read(&mut disk, &current), [entry(1, Some("new"))]);
    let compacted = current
        .compact_domain(&mut disk, identity(3), limits, root_limits)
        .unwrap();
    assert_eq!(compacted.references().len(), 2);
    assert_eq!(read(&mut disk, &compacted), [entry(1, Some("new"))]);
    assert_eq!(
        read(&mut disk, &original),
        [entry(1, Some("old")), entry(2, Some("deleted"))]
    );
    disk.crash();
    compacted.verify(&mut disk, limits).unwrap();
    original.verify(&mut disk, limits).unwrap();
}

fn seeded_engine<F: StorageFs>(
    fs: F,
    mut options: crate::storage::StoreOptions,
) -> (
    crate::storage::EngineStore<F>,
    SegmentIdentity,
    Id,
    crate::durable::Request,
) {
    use crate::{
        DataType, Identifier,
        database::Mutation,
        durable::*,
        storage::{CommitOutcome, EngineStore},
    };

    let layout = identity(3);
    options.disk_state = true;
    let mut engine = EngineStore::initialize_with_fs(fs, layout.instance.clone(), options).unwrap();
    let primary = Id::new("88000000-0000-4000-8000-000000000008").unwrap();
    let label = Id::new("88000000-0000-4000-8000-000000000009").unwrap();
    let writer = Id::new("88000000-0000-4000-8000-00000000000a").unwrap();
    let column = |column_id, name, data_type| StoredColumn {
        column_id,
        name: Identifier::new(name, false).unwrap(),
        data_type,
        nullable: false,
    };
    assert!(matches!(
        engine.create_table(
            layout.relation.clone(),
            TableDefinition {
                name: Identifier::new("facts", false).unwrap(),
                primary_key_column_id: primary.clone(),
                columns: vec![
                    column(primary, "id", DataType::Int64),
                    column(label, "label", DataType::Text)
                ],
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        engine.register_producer(
            writer.clone(),
            RegistrationDefinition {
                label: "segment writer".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    let request = Request {
        expected_commit: Some(DecimalU64::new(2)),
        schema_versions: Default::default(),
        operations: vec![Mutation::Insert {
            table_id: layout.relation.as_str().to_owned(),
            row: entry(1, Some("stored")).row.unwrap(),
        }],
    };
    (engine, layout, writer, request)
}

#[test]
fn engine_coordinator_recovers_the_logical_commit_and_its_matching_segment_root() {
    use crate::storage::{CommitOutcome, EngineStore, StoreOptions};
    let disk = ModelFs::new();
    let options = StoreOptions::default();
    let (engine, layout, writer, request) = seeded_engine(disk.clone(), options.clone());
    drop(engine);
    let orphan_case = disk.fork();
    let mut engine = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    let before = disk.trace().len();
    let CommitOutcome::Committed(receipt) = engine.submit(&writer, 1, request.clone()) else {
        panic!("data append should commit")
    };
    let after_segment_sync = disk.trace()[before..]
        .iter()
        .position(|point| point == "after:sync-dir:Segments")
        .unwrap();
    let mut orphaned = EngineStore::open_with_fs(orphan_case.clone(), options.clone()).unwrap();
    orphan_case.fail_at(orphan_case.trace().len() + after_segment_sync);
    assert!(matches!(
        orphaned.submit(&writer, 1, request.clone()),
        CommitOutcome::Rejected(_)
    ));
    assert_eq!(orphaned.published_commit(), 2);
    drop(orphaned);
    orphan_case.crash();
    let mut orphaned = EngineStore::open_with_fs(orphan_case, options.clone()).unwrap();
    let CommitOutcome::Committed(from_orphan) = orphaned.submit(&writer, 1, request.clone()) else {
        panic!("unreferenced higher segment should not block retry")
    };
    assert_eq!(from_orphan, receipt);
    assert_eq!(receipt.commit(), 3);
    assert_eq!(engine.segment_root.as_ref().unwrap().references().len(), 1);
    let mut checkpoint = Vec::new();
    let summary = crate::checkpoint::write_checkpoint_with_root(
        &mut checkpoint,
        &layout.instance,
        &engine.state,
        engine.segment_root.as_ref(),
        crate::checkpoint::CheckpointBudget::default(),
    )
    .unwrap();
    let mut reader = disk.clone();
    let (restored, measured, _, restored_root) = crate::checkpoint::read_checkpoint_with_root(
        &mut Cursor::new(&checkpoint),
        &layout.instance,
        3,
        options.limits.clone(),
        Some(&mut |root, table, schema, version, emit| {
            root.visit_base_rows(
                &mut reader,
                table,
                schema,
                version,
                SegmentLimits::default(),
                emit,
            )
        }),
    )
    .unwrap();
    assert_eq!(
        restored.database().cold_row_count(layout.relation.as_str()),
        Some(1)
    );
    assert_eq!(summary, measured);
    assert_eq!(
        restored_root.unwrap().references(),
        engine.segment_root.as_ref().unwrap().references()
    );
    assert!(
        crate::checkpoint::read_checkpoint(
            &mut Cursor::new(&checkpoint),
            &layout.instance,
            3,
            options.limits.clone()
        )
        .is_err()
    );
    let crate::storage::CheckpointOutcome::Completed(checkpoint) = engine.checkpoint() else {
        panic!("segmented store checkpoint must publish")
    };
    assert_eq!((checkpoint.cut, checkpoint.generation), (3, 2));
    drop(engine);
    disk.crash();

    let mut recovered = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    assert_eq!(
        recovered
            .database()
            .cold_row_count(layout.relation.as_str()),
        Some(1)
    );
    assert_eq!(recovered.recovery_report().replayed_frames, 0);
    let CommitOutcome::Committed(retry) = recovered.submit(&writer, 1, request) else {
        panic!("exact retry should return the durable receipt")
    };
    assert_eq!(retry, receipt);
    assert_eq!(
        recovered.segment_root.as_ref().unwrap().references().len(),
        1
    );
    drop(recovered);
    let mut tampered = disk.clone();
    tampered
        .remove_file(StorageFile::Segment {
            commit: 3,
            ordinal: 0,
        })
        .unwrap();
    let error = EngineStore::open_with_fs(disk, options)
        .err()
        .expect("committed segment is required");
    assert_eq!(error.code, "MISSING_REFERENCED_FILE");
}

#[test]
fn published_budget_estimates_track_cold_encrypted_roots_and_history_replacement() {
    use crate::{
        privacy::WorkspaceKey,
        storage::{CheckpointOutcome, CommitOutcome, EngineStore, StoreOptions},
    };
    use std::sync::Arc;

    let disk = ModelFs::new();
    let options = StoreOptions {
        disk_state: true,
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let (mut store, layout, writer, request) = seeded_engine(disk.clone(), options.clone());
    let verify = |store: &EngineStore<ModelFs>| {
        let uncached = store.state.state_bytes_estimate();
        assert_eq!(store.published_state_bytes_estimate(), uncached);
        assert_eq!(
            store.published_state_budget_bytes_estimate(),
            uncached + store.checkpoint_size.estimated_bytes(),
        );
        let generation = store.checkpoint_generation().wal.generation.get();
        assert_eq!(
            store.published_active_wal_bytes(),
            disk.files()[&format!("wal/wal-{generation:020}.log")].len() as u64,
        );
        (
            store.published_commit(),
            generation,
            store.published_active_wal_bytes(),
        )
    };
    let before = verify(&store);
    assert!(matches!(
        store.submit(&writer, 1, request),
        CommitOutcome::Committed(_)
    ));
    let appended = verify(&store);
    assert_eq!(appended.0, before.0 + 1);
    assert_eq!(appended.1, before.1);
    assert!(appended.2 > before.2);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    let checkpoint = verify(&store);
    assert_eq!(checkpoint.0, appended.0);
    assert_ne!(checkpoint.1, appended.1);
    assert!(checkpoint.2 < appended.2);
    assert!(matches!(
        store.compact_history(),
        CheckpointOutcome::Completed(_)
    ));
    let replacement = verify(&store);
    assert_eq!(replacement.0, checkpoint.0);
    assert_ne!(replacement.1, checkpoint.1);
    drop(store);
    disk.crash();
    let mut restored = EngineStore::open_with_fs(disk.clone(), options).unwrap();
    assert_eq!(verify(&restored), replacement);
    let mut read = Vec::new();
    let pin = restored.pin_base_rows(&layout.relation).unwrap();
    restored
        .visit_pinned_base(&pin, |row| {
            read.push(row.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(read, [entry(1, Some("stored")).row.unwrap()]);
}

#[cfg(unix)]
#[test]
fn native_backup_reopens_a_checkpoint_and_tail_with_their_required_segments() {
    use crate::{
        database::Mutation,
        limits::Limits,
        storage::{
            BackupLimits, CheckpointOutcome, ColdSource, CommitOutcome, EngineStore, NativeFs,
            StoreLifecycle, StoreOptions, restore_backup, verify_backup,
        },
    };
    use std::{
        fs,
        os::unix::fs::DirBuilderExt,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
    }
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let parent =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/segment-backup-tests");
    fs::create_dir_all(&parent).unwrap();
    let root = Temp(parent.join(format!(
        "{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let path = root.0.join("source");
    let (mut engine, layout, writer, mut request) =
        seeded_engine(NativeFs::new(&path).unwrap(), StoreOptions::default());
    assert!(matches!(
        engine.submit(&writer, 1, request.clone()),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    request.expected_commit = Some(crate::durable::DecimalU64::new(3));
    request.operations = vec![Mutation::Upsert {
        table_id: layout.relation.as_str().into(),
        row: entry(1, Some("tail")).row.unwrap(),
    }];
    assert!(matches!(
        engine.submit(&writer, 2, request),
        CommitOutcome::Committed(_)
    ));
    drop(engine);

    let limits = BackupLimits::default();
    let package = root.0.join("package");
    let backup = ColdSource::open(&path, Limits::default())
        .unwrap()
        .backup_to(&package, limits.clone())
        .unwrap();
    assert_eq!(backup.commit, 4);
    assert_eq!(
        verify_backup(&package, Limits::default(), limits.clone()).unwrap(),
        backup
    );
    let restored = root.0.join("restored");
    restore_backup(&package, &restored, StoreOptions::default(), limits.clone()).unwrap();
    let recovered = EngineStore::open(restored, StoreOptions::default()).unwrap();
    assert_eq!(
        recovered
            .database()
            .cold_row_count(layout.relation.as_str()),
        Some(1)
    );
    {
        let mut fs = NativeFs::new(root.0.join("restored")).unwrap();
        let mut labels = Vec::new();
        recovered
            .segment_root
            .as_ref()
            .unwrap()
            .read_domain(&mut fs, &layout, SegmentLimits::default(), |entry| {
                labels.push(entry.row.unwrap()[1].clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(labels, [Value::Text(Some("tail".into()))]);
    }
    assert_eq!(recovered.recovery_report().replayed_frames, 1);
    assert_eq!(
        recovered.lifecycle(),
        StoreLifecycle::ReconciliationRequired
    );
    let file = StorageFile::Segment {
        commit: 4,
        ordinal: 0,
    };
    fs::remove_file(package.join("data").join(file.relative())).unwrap();
    assert!(verify_backup(&package, Limits::default(), limits).is_err());
}

#[test]
fn writer_compacts_a_full_domain_and_reopens_the_combined_transaction() {
    use crate::{
        database::Mutation,
        durable::Request,
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    let disk = ModelFs::new();
    let options = StoreOptions::default();
    let (mut store, layout, writer, request) = seeded_engine(disk.clone(), options.clone());
    assert!(matches!(
        store.submit(&writer, 1, request),
        CommitOutcome::Committed(_)
    ));
    for sequence in 2..=38 {
        let request = Request {
            expected_commit: None,
            schema_versions: Default::default(),
            operations: vec![
                Mutation::Upsert {
                    table_id: layout.relation.as_str().to_owned(),
                    row: entry(2, Some(&sequence.to_string())).row.unwrap(),
                },
                Mutation::Delete {
                    table_id: layout.relation.as_str().to_owned(),
                    key: Value::Int64(Some(1)),
                },
            ],
        };
        let outcome = store.submit(&writer, sequence, request);
        assert!(
            matches!(outcome, CommitOutcome::Committed(_)),
            "{sequence}: {outcome:?}"
        );
    }
    assert!(store.segment_root.as_ref().unwrap().references().len() < MAX_MERGE_SOURCES);
    drop(store);
    disk.crash();
    let store = EngineStore::open_with_fs(disk.clone(), options).unwrap();
    assert_eq!(store.published_commit(), 40);
    let mut entries = Vec::new();
    store
        .segment_root
        .as_ref()
        .unwrap()
        .read_domain(
            &mut disk.clone(),
            &layout,
            SegmentLimits::default(),
            |entry| {
                entries.push(entry);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(entries, [entry(2, Some("38"))]);
}

#[test]
fn disk_reserve_rejects_before_staging_a_segment() {
    use crate::storage::{CommitOutcome, StoreOptions};
    let disk = ModelFs::new();
    let (mut engine, _, writer, request) = seeded_engine(disk.clone(), StoreOptions::default());
    disk.free_space(0);
    let prior = disk.files();
    let outcome = engine.submit(&writer, 1, request);
    assert!(matches!(outcome, CommitOutcome::Rejected(_)), "{outcome:?}");
    assert_eq!(disk.files(), prior);
    assert_eq!(engine.published_commit(), 2);
}

#[test]
fn a_segmented_commit_must_be_replayable_at_the_admitted_memory_limit() {
    use crate::{
        database::Mutation,
        limits::Limits,
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    let disk = ModelFs::new();
    let options = StoreOptions {
        limits: Limits {
            max_staged_bytes: 466_944,
            ..Limits::default()
        },
        ..StoreOptions::default()
    };
    let (mut engine, layout, writer, mut request) = seeded_engine(disk.clone(), options.clone());
    request.operations = vec![Mutation::Upsert {
        table_id: layout.relation.as_str().into(),
        row: entry(1, Some(&"x".repeat(12_288))).row.unwrap(),
    }];
    let outcome = engine.submit(&writer, 1, request);
    assert!(!matches!(outcome, CommitOutcome::Unknown(_)), "{outcome:?}");
    let cut = engine.published_commit();
    drop(engine);
    disk.crash();
    let engine = EngineStore::open_with_fs(disk, options).unwrap();
    assert_eq!(engine.published_commit(), cut);
}

#[test]
fn checkpoint_preserves_segments_until_their_recovery_generation_retires() {
    checkpoint_retirement_case(false);
    checkpoint_retirement_case(true);
}

fn checkpoint_retirement_case(hold_pin: bool) {
    use crate::{
        database::Mutation,
        durable::DecimalU64,
        storage::{CheckpointOutcome, CommitOutcome, EngineStore, StoreOptions},
    };
    let disk = ModelFs::new();
    let options = StoreOptions::default();
    let (mut store, layout, writer, mut request) = seeded_engine(disk.clone(), options.clone());
    let earliest = StorageFile::Segment {
        commit: 3,
        ordinal: 0,
    };
    assert!(matches!(
        store.submit(&writer, 1, request.clone()),
        CommitOutcome::Committed(_)
    ));
    let pin = hold_pin.then(|| store.pin_base_rows(&layout.relation).unwrap());
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    assert_eq!(
        store
            .last_checkpoint_profile()
            .unwrap()
            .phases
            .candidate
            .as_ref()
            .unwrap()
            .verification,
        crate::storage::CheckpointVerification::Reconstructed,
    );
    for sequence in 2..=18 {
        request.expected_commit = Some(DecimalU64::new(sequence + 1));
        request.operations = vec![Mutation::Upsert {
            table_id: layout.relation.as_str().to_owned(),
            row: entry(1, Some(&sequence.to_string())).row.unwrap(),
        }];
        let outcome = store.submit(&writer, sequence, request.clone());
        assert!(
            matches!(outcome, CommitOutcome::Committed(_)),
            "{sequence}: {outcome:?}"
        );
    }
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    assert!(disk.file_exists(earliest).unwrap());
    if !hold_pin {
        drop(store);
        let mut missing = disk.fork();
        missing
            .remove_file(StorageFile::Segment {
                commit: 4,
                ordinal: 0,
            })
            .unwrap();
        let error = EngineStore::open_with_fs(missing, options.clone())
            .err()
            .unwrap();
        assert_eq!(error.code, "MISSING_REFERENCED_FILE");
        disk.crash();
        store = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    }
    assert!(disk.file_exists(earliest).unwrap());
    request.expected_commit = Some(DecimalU64::new(20));
    request.operations = vec![Mutation::Delete {
        table_id: layout.relation.as_str().to_owned(),
        key: Value::Int64(Some(1)),
    }];
    assert!(matches!(
        store.submit(&writer, 19, request.clone()),
        CommitOutcome::Committed(_)
    ));
    let outcome = store.checkpoint();
    assert!(
        matches!(outcome, CheckpointOutcome::Completed(_)),
        "{outcome:?}"
    );
    assert_eq!(disk.file_exists(earliest).unwrap(), hold_pin);
    if let Some(pin) = pin {
        assert_eq!(pin.commit(), 3);
        let mut rows = Vec::new();
        store
            .visit_pinned_base(&pin, |row| {
                rows.push(row.clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, [entry(1, Some("stored")).row.unwrap()]);
        drop(pin);
        disk.free_space(0);
        assert!(matches!(
            store.checkpoint(),
            CheckpointOutcome::Completed(report) if report.already_current && report.retired_files > 0
        ));
        assert!(!disk.file_exists(earliest).unwrap());
    }
    drop(store);
    disk.crash();
    let store = EngineStore::open_with_fs(disk, options).unwrap();
    assert_eq!(store.published_commit(), 21);
    assert_eq!(
        store.database().cold_row_count(layout.relation.as_str()),
        Some(0)
    );
}

#[test]
fn coordinator_loads_old_images_and_retracts_in_a_disk_relation_larger_than_ram_budget() {
    use crate::{
        Identifier,
        database::Mutation,
        durable::{DecimalU64, Request},
        limits::Limits,
        storage::{CommitOutcome, StoreOptions},
    };

    let disk = ModelFs::new();
    let limits = Limits {
        max_state_bytes: 70_000,
        ..Limits::default()
    };
    let options = StoreOptions {
        limits,
        ..StoreOptions::default()
    };
    let (mut engine, layout, writer, _) = seeded_engine(disk.clone(), options.clone());
    let view = Id::new("88000000-0000-4000-8000-00000000000b").unwrap();
    assert!(matches!(
        engine.register_view(
            view.clone(),
            Identifier::new("total", false).unwrap(),
            "SELECT COUNT(*) AS n FROM facts".into()
        ),
        CommitOutcome::Committed(_)
    ));

    for sequence in 1..=12 {
        let request = Request {
            expected_commit: None,
            schema_versions: Default::default(),
            operations: vec![Mutation::Insert {
                table_id: layout.relation.as_str().to_owned(),
                row: entry(sequence as i64, Some(&"x".repeat(8192))).row.unwrap(),
            }],
        };
        let outcome = engine.submit(&writer, sequence, request);
        assert!(
            matches!(outcome, CommitOutcome::Committed(_)),
            "{sequence}: {outcome:?}"
        );
    }
    assert_eq!(
        engine.database().cold_row_count(layout.relation.as_str()),
        Some(12)
    );
    let delete = Request {
        expected_commit: Some(DecimalU64::new(15)),
        schema_versions: Default::default(),
        operations: vec![Mutation::Delete {
            table_id: layout.relation.as_str().to_owned(),
            key: Value::Int64(Some(1)),
        }],
    };
    let CommitOutcome::Committed(receipt) = engine.submit(&writer, 13, delete.clone()) else {
        panic!("cold retraction should commit")
    };
    assert_eq!(receipt.commit(), 16);
    assert_eq!(
        engine
            .snapshot(view.as_str())
            .unwrap()
            .result
            .rows()
            .iter()
            .next()
            .unwrap()
            .0,
        &vec![Value::Int128(Some(11))]
    );
    let mut persisted_bytes = 0;
    let mut reader = disk.clone();
    engine
        .segment_root
        .as_ref()
        .unwrap()
        .read_domain(&mut reader, &layout, SegmentLimits::default(), |row| {
            persisted_bytes += row.row.map_or(0, |row| crate::memory::row(&row));
            Ok(())
        })
        .unwrap();
    assert!(persisted_bytes > options.limits.max_state_bytes);
    assert!(engine.state.state_bytes_estimate() <= options.limits.max_state_bytes);
    let before = disk.trace().len();
    disk.fail_at(before);
    assert!(
        matches!(engine.submit(&writer, 13, delete), CommitOutcome::Committed(retry) if retry == receipt)
    );
    assert_eq!(disk.trace().len(), before);
    drop(engine);
    disk.crash();
    let mut recovered =
        crate::storage::EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    assert_eq!(recovered.published_commit(), 16);
    assert_eq!(
        recovered
            .database()
            .cold_row_count(layout.relation.as_str()),
        Some(11)
    );
    assert_eq!(
        recovered
            .snapshot(view.as_str())
            .unwrap()
            .result
            .rows()
            .iter()
            .next()
            .unwrap()
            .0,
        &vec![Value::Int128(Some(11))]
    );
    let outcome = recovered.submit(
        &writer,
        14,
        Request {
            expected_commit: Some(DecimalU64::new(16)),
            schema_versions: Default::default(),
            operations: vec![Mutation::Delete {
                table_id: layout.relation.as_str().to_owned(),
                key: Value::Int64(Some(2)),
            }],
        },
    );
    assert!(
        matches!(outcome, CommitOutcome::Committed(_)),
        "{outcome:?}"
    );
    assert_eq!(
        recovered
            .database()
            .cold_row_count(layout.relation.as_str()),
        Some(10)
    );
    let outcome = recovered.checkpoint();
    let crate::storage::CheckpointOutcome::Completed(checkpoint) = outcome else {
        panic!("cold checkpoint should publish: {outcome:?}")
    };
    assert_eq!(checkpoint.cut, 17);
    assert!(checkpoint.bytes < persisted_bytes);
    drop(recovered);
    disk.crash();
    let recovered =
        crate::storage::EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    assert_eq!(recovered.recovery_report().replayed_frames, 0);
    assert_eq!(
        recovered
            .database()
            .cold_row_count(layout.relation.as_str()),
        Some(10),
    );
    assert_eq!(
        recovered
            .snapshot(view.as_str())
            .unwrap()
            .result
            .rows()
            .iter()
            .next()
            .unwrap()
            .0,
        &vec![Value::Int128(Some(10))],
    );
    drop(recovered);
    let file = StorageFile::Segment {
        commit: 9,
        ordinal: 0,
    };
    let mut disk = disk;
    disk.remove_file(file).unwrap();
    assert!(crate::storage::EngineStore::open_with_fs(disk, options).is_err());
}

#[test]
fn building_and_replacing_a_loaded_disk_view_replays_at_the_same_cuts() {
    use crate::{
        Identifier,
        durable::{BuildViewRequest, DecimalU64, ReplaceViewRequest, ViewLifecycleRequest},
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    let disk = ModelFs::new();
    let (mut engine, layout, writer, request) =
        seeded_engine(disk.clone(), StoreOptions::default());
    assert!(matches!(
        engine.submit(&writer, 1, request),
        CommitOutcome::Committed(_)
    ));
    let view = Id::new("88000000-0000-4000-8000-00000000000b").unwrap();
    let build = ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: Id::new("88000000-0000-4000-8000-00000000000c").unwrap(),
        view_id: view.clone(),
        name: Identifier::new("loaded", false).unwrap(),
        sql: "SELECT COUNT(*) AS n FROM facts".into(),
        expected_commit: Some(DecimalU64::new(3)),
    });
    let outcome = engine.apply_view_lifecycle(build.clone());
    let CommitOutcome::Committed(receipt) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(receipt.commit(), 4);
    let replaced = engine.apply_view_lifecycle(ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: Id::new("88000000-0000-4000-8000-00000000000d").unwrap(),
        view_id: view.clone(),
        expected_generation: DecimalU64::new(1),
        sql: "SELECT COUNT(*) AS n FROM facts WHERE label IS NULL".into(),
        expected_commit: Some(DecimalU64::new(4)),
    }));
    assert!(
        matches!(replaced, CommitOutcome::Committed(_)),
        "{replaced:?}"
    );
    let expected = engine.snapshot(view.as_str()).unwrap();
    assert_eq!(
        expected.result.rows().iter().next(),
        Some((&vec![Value::Int128(Some(0))], &1))
    );
    drop(engine);
    disk.crash();
    let mut engine = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(engine.snapshot(view.as_str()).unwrap(), expected);
    assert!(
        matches!(engine.apply_view_lifecycle(build), CommitOutcome::Committed(retry) if retry == receipt)
    );
    assert_eq!(engine.published_commit(), 5);
    assert_eq!(
        engine.database().cold_row_count(layout.relation.as_str()),
        Some(1)
    );
    assert_eq!(
        engine.base_snapshot().unwrap_err().code,
        "COLD_STORAGE_REQUIRED"
    );
}

#[test]
fn every_compaction_io_interruption_keeps_a_complete_old_or_new_cut() {
    use crate::{
        database::Mutation,
        durable::{DecimalU64, Request},
        storage::{CommitOutcome, EngineStore, StoreOptions},
    };
    let disk = ModelFs::new();
    let options = StoreOptions::default();
    let (mut engine, layout, writer, mut request) = seeded_engine(disk.clone(), options.clone());
    for sequence in 1..=16 {
        request.expected_commit = Some(DecimalU64::new(sequence + 1));
        request.operations = vec![Mutation::Upsert {
            table_id: layout.relation.as_str().to_owned(),
            row: entry(1, Some(&sequence.to_string())).row.unwrap(),
        }];
        assert!(matches!(
            engine.submit(&writer, sequence, request.clone()),
            CommitOutcome::Committed(_)
        ));
    }
    drop(engine);
    let mutate = Request {
        expected_commit: Some(DecimalU64::new(18)),
        schema_versions: Default::default(),
        operations: vec![Mutation::Upsert {
            table_id: layout.relation.as_str().to_owned(),
            row: entry(1, Some("compacted")).row.unwrap(),
        }],
    };
    let reference_disk = disk.fork();
    let mut reference = EngineStore::open_with_fs(reference_disk.clone(), options.clone()).unwrap();
    let start = reference_disk.trace().len();
    assert!(matches!(
        reference.submit(&writer, 17, mutate.clone()),
        CommitOutcome::Committed(_)
    ));
    let effects = reference_disk.trace().len() - start;
    for failed in 0..effects {
        let attempt = disk.fork();
        let mut engine = EngineStore::open_with_fs(attempt.clone(), options.clone()).unwrap();
        attempt.fail_at(attempt.trace().len() + failed);
        let outcome = engine.submit(&writer, 17, mutate.clone());
        drop(engine);
        attempt.crash();
        let mut recovered = EngineStore::open_with_fs(attempt.clone(), options.clone())
            .unwrap_or_else(|error| panic!("{failed} {outcome:?}: {error:?}"));
        let cut = recovered.published_commit();
        assert!(matches!(cut, 18 | 19), "{failed} {outcome:?}: {cut}");
        if matches!(outcome, CommitOutcome::Committed(_)) {
            assert_eq!(cut, 19, "{failed}");
        }
        let pin = recovered.pin_base_rows(&layout.relation).unwrap();
        let mut rows = Vec::new();
        recovered
            .visit_pinned_base(&pin, |row| {
                rows.push(row.clone());
                Ok(())
            })
            .unwrap();
        let label = if cut == 19 { "compacted" } else { "16" };
        assert_eq!(
            rows,
            [entry(1, Some(label)).row.unwrap()],
            "{failed} {outcome:?}"
        );
        assert!(
            matches!(
                recovered.submit(&writer, 17, mutate.clone()),
                CommitOutcome::Committed(_)
            ),
            "{failed} {outcome:?}"
        );
        assert_eq!(recovered.published_commit(), 19, "{failed}");
    }
}
