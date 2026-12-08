mod crash_support;
#[allow(dead_code)]
mod oracle_support;
mod storage_support;
use crash_support::*;
use rowvane_core::{
    Value,
    checkpoint::{CheckpointBudget, measure_checkpoint},
    durable::*,
    journal::JournalIo,
    limits::Limits,
    storage::*,
};
use std::{
    io::{Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use storage_support::ModelFs;
fn prepared() -> (ModelFs, EngineStore<ModelFs>) {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    (disk, store)
}
fn no_mutations(trace: &[String]) {
    for op in trace {
        assert!(
            ![
                "write:",
                "sync:",
                "sync-dir:",
                "set-len:",
                "truncate:",
                "create:",
                "create-dir:",
                "rename:",
                "remove:"
            ]
            .iter()
            .any(|bad| op.contains(bad)),
            "source mutated: {op}"
        );
    }
}
fn append(disk: &ModelFs, generation: u64, bytes: &[u8]) {
    let mut f = disk
        .clone()
        .open_file(StorageFile::Wal(generation))
        .unwrap();
    f.seek(SeekFrom::End(0)).unwrap();
    f.write_all(bytes).unwrap();
    f.sync_all().unwrap();
}
#[test]
fn cold_inspection_holds_process_lock_and_never_writes_or_syncs_source() {
    let (disk, mut store) = prepared();
    let captured = Arc::new(Mutex::new(None));
    let capture = captured.clone();
    store.set_observer(move |point, state| {
        if point == CommitPoint::Published {
            *capture.lock().unwrap() = Some(
                measure_checkpoint(&id(INSTANCE), state, CheckpointBudget::default()).unwrap(),
            );
        }
    });
    success(store.submit(&id(PRODUCER), 2, request()));
    let expected = captured.lock().unwrap().take().unwrap();
    let expected_status = store.producer_status(&id(PRODUCER)).unwrap();
    assert_eq!(
        ColdSource::open_with_fs(disk.clone(), Limits::default())
            .err()
            .unwrap()
            .code,
        "DATA_DIRECTORY_LOCKED"
    );
    drop(store);
    let before = disk.files();
    let start = disk.trace().len();
    let source = ColdSource::open_with_fs(disk.clone(), Limits::default()).unwrap();
    let report = source.report();
    assert_eq!(report.instance_id, id(INSTANCE));
    assert_eq!(report.commit, NEW_COMMIT);
    assert_eq!(report.replayed_frames, 1);
    assert_eq!(report.incomplete_tail_bytes, 0);
    assert_eq!(
        report.valid_wal_bytes,
        before[&StorageFile::Wal(2).relative()].len() as u64
    );
    assert_eq!(report.logical_sha256, expected.logical_sha256);
    assert_eq!(report.derived_sha256, expected.derived_sha256);
    assert_eq!(
        source.base_snapshot().unwrap()[0].rows,
        expected_rows(NEW_COMMIT)
    );
    assert_eq!(
        source.base_snapshot().unwrap()[1].rows,
        expected_labels(NEW_COMMIT)
    );
    assert_eq!(
        source.snapshot(BASE_VIEW).unwrap().result.rows(),
        &expected_rows(NEW_COMMIT)
            .into_iter()
            .map(|r| (r, 1))
            .collect::<std::collections::BTreeMap<_, _>>()
    );
    assert_eq!(
        source.producer_status(&id(PRODUCER)).unwrap(),
        expected_status
    );
    assert_eq!(
        source
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        2
    );
    assert_eq!(
        source.snapshot(VIEW).unwrap().result.rows(),
        &std::collections::BTreeMap::from([(
            vec![Value::Int128(Some(1)), Value::Int128(Some(-5))],
            1
        )])
    );
    assert_eq!(
        EngineStore::open_with_fs(disk.clone(), StoreOptions::default())
            .err()
            .unwrap()
            .code,
        "DATA_DIRECTORY_LOCKED"
    );
    assert_eq!(
        ColdSource::open_with_fs(disk.clone(), Limits::default())
            .err()
            .unwrap()
            .code,
        "DATA_DIRECTORY_LOCKED"
    );
    no_mutations(&disk.trace()[start..]);
    assert_eq!(disk.files(), before);
    drop(source);
    disk.crash();
    assert_eq!(disk.files(), before);
    let mut normal = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    let trace = disk.trace();
    assert_eq!(
        success(normal.submit(&id(PRODUCER), 2, request())).commit(),
        NEW_COMMIT
    );
    assert_eq!(disk.trace(), trace);
}
#[test]
fn cold_inspection_preserves_complete_unknown_outcome_and_valid_incomplete_eof() {
    // Build an independent same-history frame8 body to represent an incomplete,
    // never acknowledged append on the source. Do not truncate acknowledged data.
    let (control, mut owner) = prepared();
    success(owner.submit(&id(PRODUCER), 2, request()));
    let offset = control.files()[&StorageFile::Wal(2).relative()].len();
    success(owner.submit(
        &id(PRODUCER),
        3,
        Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: vec![],
        },
    ));
    let frame = control.files()[&StorageFile::Wal(2).relative()][offset..].to_vec();
    let (disk, mut store) = prepared();
    store.set_observer(|point, _| {
        if point == CommitPoint::Synchronized {
            panic!("owned sync-before-response boundary");
        }
    });
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| store.submit(
            &id(PRODUCER),
            2,
            request()
        )))
        .is_err()
    );
    drop(store);
    append(&disk, 2, &frame[..frame.len() - 8]);
    let before = disk.files();
    let start = disk.trace().len();
    let source = ColdSource::open_with_fs(disk.clone(), Limits::default()).unwrap();
    assert_eq!(source.report().commit, NEW_COMMIT);
    assert_eq!(source.report().replayed_frames, 1);
    assert_eq!(
        source.report().incomplete_tail_bytes,
        frame.len() as u64 - 8
    );
    assert_eq!(
        source.base_snapshot().unwrap()[0].rows,
        expected_rows(NEW_COMMIT)
    );
    no_mutations(&disk.trace()[start..]);
    assert_eq!(disk.files(), before);
    drop(source);
    let recovered = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(recovered.published_commit(), NEW_COMMIT);
    assert_eq!(
        recovered.recovery_report().repaired_tail_bytes,
        frame.len() as u64 - 8
    );
    assert!(recovered.recovery_report().quarantine_file.is_some());
}
#[test]
fn cold_inspection_rejects_corruption_and_inadequate_memory_without_source_changes() {
    for corrupt in [false, true] {
        let (disk, mut store) = prepared();
        success(store.submit(&id(PRODUCER), 2, request()));
        drop(store);
        if corrupt {
            let role = StorageFile::Wal(2);
            let mut bytes = disk.files()[&role.relative()].clone();
            *bytes.last_mut().unwrap() ^= 1;
            let mut f = disk.clone().open_file(role).unwrap();
            f.seek(SeekFrom::Start(0)).unwrap();
            f.write_all(&bytes).unwrap();
            f.sync_all().unwrap();
        }
        let before = disk.files();
        let start = disk.trace().len();
        let limits = if corrupt {
            Limits::default()
        } else {
            Limits {
                max_staged_bytes: 1024,
                ..Limits::default()
            }
        };
        let err = ColdSource::open_with_fs(disk.clone(), limits)
            .err()
            .unwrap();
        if !corrupt {
            assert_eq!(err.code, "RECOVERY_RESOURCE_INCOMPATIBLE");
        } else {
            assert_ne!(err.code, "NOT_IMPLEMENTED");
        }
        no_mutations(&disk.trace()[start..]);
        assert_eq!(disk.files(), before);
    }
}
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;
#[test]
fn owned_crash_child() {
    use std::io::Write;
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    assert_eq!(
        std::fs::read(root.join("OWNED_COLD_INSPECTION")).unwrap(),
        b"rowvane-owned-cold-inspection-v1"
    );
    assert_eq!(
        std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap(),
        "prepared"
    );
    let store = EngineStore::open(root.join("db"), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), OLD_COMMIT);
    println!("ROWVANE_PHASE {{\"phase\":\"prepared\",\"commit\":6}}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}
#[test]
fn native_cold_source_refuses_owned_live_process_then_reads_all_immutable_0400_files() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let temp = Temp::new();
    let root = temp.0.join("db");
    fs::write(
        temp.0.join("OWNED_COLD_INSPECTION"),
        b"rowvane-owned-cold-inspection-v1",
    )
    .unwrap();
    let mut store = EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    let mut child = supervisor::Supervisor::launch(
        &std::env::current_exe().unwrap(),
        &temp.0,
        supervisor::Phase::Prepared,
        &temp.0.join("stderr.log"),
    );
    assert_eq!(
        ColdSource::open(&root, Limits::default())
            .err()
            .unwrap()
            .code,
        "DATA_DIRECTORY_LOCKED"
    );
    assert!(!child.kill_and_wait().success());
    let roles = [
        StorageFile::Lock,
        StorageFile::Identity,
        StorageFile::Manifest,
        StorageFile::Checkpoint(OLD_COMMIT),
        StorageFile::Wal(2),
    ];
    for role in roles {
        fs::set_permissions(
            root.join(role.relative()),
            fs::Permissions::from_mode(0o400),
        )
        .unwrap();
    }
    let before: Vec<_> = roles
        .iter()
        .map(|r| fs::read(root.join(r.relative())).unwrap())
        .collect();
    let source = ColdSource::open(&root, Limits::default()).unwrap();
    assert_eq!(source.report().commit, OLD_COMMIT);
    assert_eq!(source.report().replayed_frames, 0);
    assert_eq!(
        source.base_snapshot().unwrap()[0].rows,
        expected_rows(OLD_COMMIT)
    );
    drop(source);
    for (role, bytes) in roles.into_iter().zip(before) {
        assert_eq!(fs::read(root.join(role.relative())).unwrap(), bytes);
    }
}
#[test]
fn unsupported_manifest_refuses_readonly_with_exact_source_evidence() {
    let (disk, store) = prepared();
    drop(store);
    let role = StorageFile::Manifest;
    let original = disk.files()[&role.relative()].clone();
    let mut value: serde_json::Value =
        serde_json::from_slice(&original[32..original.len() - 16]).unwrap();
    value["format_version"] = serde_json::json!("4");
    let payload = serde_json::to_vec(&value).unwrap();
    let mut bytes = original[..32].to_vec();
    bytes[16..24].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes[24..28].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
    bytes.extend_from_slice(b"RVNMEND1");
    let mut f = disk.clone().open_file(role).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&bytes).unwrap();
    f.set_len(bytes.len() as u64).unwrap();
    f.sync_all().unwrap();
    let before = disk.files();
    let start = disk.trace().len();
    assert_eq!(
        ColdSource::open_with_fs(disk.clone(), Limits::default())
            .err()
            .unwrap()
            .code,
        "UNSUPPORTED_STORAGE_FORMAT"
    );
    no_mutations(&disk.trace()[start..]);
    assert_eq!(disk.files(), before);
}
mod checkpoint_support;
#[test]
fn terminal_exhausted_cold_source_is_readable_without_any_source_write() {
    use rowvane_core::checkpoint::write_checkpoint;
    use sha2::{Digest, Sha256};
    let disk = ModelFs::new();
    drop(OwnedDirectory::initialize_with(disk.clone(), id(INSTANCE)).unwrap());
    let mut snapshot = checkpoint_support::fixture().snapshot_state().unwrap();
    snapshot.commit = DecimalU64::new(u64::MAX);
    snapshot.producers[0].high_water_sequence = DecimalU64::new(u64::MAX - 3);
    snapshot.producers[0]
        .latest_receipt
        .as_mut()
        .unwrap()
        .commit = DecimalU64::new(u64::MAX);
    let mut body: Request =
        serde_json::from_str(snapshot.producers[0].latest_request_json.as_ref().unwrap()).unwrap();
    body.expected_commit = None;
    snapshot.producers[0].latest_request_json =
        Some(String::from_utf8(request_bytes(&body).unwrap()).unwrap());
    snapshot.producers[0].latest_request_sha256 = Some(request_sha256(&body).unwrap());
    let state = DurableState::from_snapshot(snapshot, Limits::default()).unwrap();
    let mut cp = Vec::new();
    let summary =
        write_checkpoint(&mut cp, &id(INSTANCE), &state, CheckpointBudget::default()).unwrap();
    let wal = MetadataRecord::WalHeader(WalHeaderMetadata {
        format_version: DecimalU64::new(1),
        semantic_version: DecimalU64::new(1),
        instance_id: id(INSTANCE),
        generation: DecimalU64::new(2),
        first_commit: DecimalU64::new(u64::MAX),
    });
    let wal = encode_metadata(&wal).unwrap();
    let manifest = MetadataRecord::ManifestV2(CheckpointManifest {
        format_version: DecimalU64::new(2),
        semantic_version: DecimalU64::new(1),
        instance_id: id(INSTANCE),
        checkpoint: CheckpointReference {
            file: StorageFile::Checkpoint(u64::MAX).name(),
            commit: DecimalU64::new(u64::MAX),
            sha256: summary.file_sha256.clone(),
        },
        wal: WalReference {
            file: StorageFile::Wal(2).name(),
            generation: DecimalU64::new(2),
            first_commit: DecimalU64::new(u64::MAX),
            header_sha256: format!("{:x}", Sha256::digest(&wal)),
        },
        previous: None,
        exhausted: true,
    });
    let temp = StorageFile::ManifestAttempt {
        generation: 2,
        slot: 0,
    };
    for (role, bytes) in [
        (StorageFile::Checkpoint(u64::MAX), cp),
        (StorageFile::Wal(2), wal),
        (temp, encode_metadata(&manifest).unwrap()),
    ] {
        let mut f = disk.clone().create_file(role).unwrap();
        f.write_all(&bytes).unwrap();
        f.sync_all().unwrap();
    }
    let mut fs = disk.clone();
    fs.sync_dir(StorageDir::Wal).unwrap();
    fs.sync_dir(StorageDir::Checkpoints).unwrap();
    fs.rename(temp, StorageFile::Manifest).unwrap();
    fs.sync_dir(StorageDir::Root).unwrap();
    let before = disk.files();
    let start = disk.trace().len();
    let source = ColdSource::open_with_fs(disk.clone(), Limits::default()).unwrap();
    assert_eq!(source.report().commit, u64::MAX);
    assert_eq!(source.report().replayed_frames, 0);
    assert_eq!(source.report().incomplete_tail_bytes, 0);
    assert_eq!(source.report().derived_sha256, summary.derived_sha256);
    no_mutations(&disk.trace()[start..]);
    assert_eq!(disk.files(), before);
}
#[test]
fn checksummed_semantically_foreign_complete_frame_cannot_be_inspected_as_valid() {
    use rowvane_core::journal::{Frame, MAX_FRAME_BYTES, RecordKind, encode_frame};
    let (disk, mut store) = prepared();
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    let role = StorageFile::Wal(2);
    let wal = disk.files()[&role.relative()].clone();
    let header = u64::from_le_bytes(wal[16..24].try_into().unwrap()) as usize + 48;
    let mut body: serde_json::Value =
        serde_json::from_slice(&wal[header + 72..wal.len() - 24]).unwrap();
    body["producer_id"] = serde_json::json!(TABLE);
    let transition: Transition = serde_json::from_value(body).unwrap();
    let payload = encode_transition(&transition).unwrap();
    let frame = Frame {
        kind: RecordKind::DataBatch,
        instance: u128::from_str_radix(&INSTANCE.replace('-', ""), 16)
            .unwrap()
            .to_be_bytes(),
        generation: 2,
        commit: NEW_COMMIT,
        previous_commit: OLD_COMMIT,
        payload,
    };
    let mut altered = wal[..header].to_vec();
    altered.extend_from_slice(&encode_frame(&frame, MAX_FRAME_BYTES - 96).unwrap());
    let mut f = disk.clone().open_file(role).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&altered).unwrap();
    f.set_len(altered.len() as u64).unwrap();
    f.sync_all().unwrap();
    let before = disk.files();
    let start = disk.trace().len();
    assert_eq!(
        ColdSource::open_with_fs(disk.clone(), Limits::default())
            .err()
            .unwrap()
            .code,
        "REPLAY_MISMATCH"
    );
    no_mutations(&disk.trace()[start..]);
    assert_eq!(disk.files(), before);
}
