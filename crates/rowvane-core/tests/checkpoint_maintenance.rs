mod crash_support;
#[allow(dead_code)]
mod oracle_support;
mod storage_support;
use crash_support::*;
use rowvane_core::{checkpoint::*, durable::*, storage::*};
use std::sync::{Arc, Mutex};
use storage_support::ModelFs;
fn options() -> StoreOptions {
    StoreOptions {
        checkpoint_wal_bytes: 0,
        checkpoint_commits: 0,
        ..StoreOptions::default()
    }
}
fn prepared() -> (ModelFs, EngineStore<ModelFs>) {
    let disk = ModelFs::new();
    let mut store = EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), options()).unwrap();
    populate(&mut store);
    (disk, store)
}
fn completed(outcome: CheckpointOutcome) -> CheckpointReport {
    match outcome {
        CheckpointOutcome::Completed(report) => report,
        other => panic!("checkpoint: {other:?}"),
    }
}
fn reference(disk: &ModelFs) -> GenerationReference {
    match decode_metadata(&disk.files()["MANIFEST"], MetadataKind::Manifest).unwrap() {
        MetadataRecord::Manifest(p) => GenerationReference {
            checkpoint: p.checkpoint,
            wal: p.wal,
        },
        MetadataRecord::ManifestV2(p) => GenerationReference {
            checkpoint: p.checkpoint,
            wal: p.wal,
        },
        MetadataRecord::ManifestV3(p) => GenerationReference {
            checkpoint: p.checkpoint,
            wal: p.wal,
        },
        _ => unreachable!(),
    }
}

#[test]
fn checkpoint_profile_is_exact_success_only_and_run_local() {
    let (disk, mut store) = prepared();
    assert!(store.last_checkpoint_profile().is_none());
    let rotated = completed(store.checkpoint());
    let profile = store.last_checkpoint_profile().unwrap();
    assert_eq!(profile.trigger, CheckpointTrigger::Manual);
    assert_eq!(profile.cut, rotated.cut);
    assert_eq!(profile.generation, rotated.generation);
    assert_eq!(u128::from(profile.elapsed_nanos), rotated.pause_nanos);
    assert!(!profile.already_current);
    let phases = &profile.phases;
    let candidate = phases.candidate.as_ref().unwrap();
    assert_eq!(candidate.verification, CheckpointVerification::Digest);
    let timed = phases.prepare_nanos
        + phases.retained_verify_nanos.unwrap()
        + candidate.write_nanos.unwrap()
        + candidate.verify_nanos
        + phases.publish_nanos.unwrap();
    assert!(timed <= profile.elapsed_nanos);
    assert!(phases.pending_retirement_nanos.is_none() && phases.retire_nanos.is_none());

    let same_cut = completed(store.checkpoint());
    let profile = store.last_checkpoint_profile().unwrap().clone();
    assert!(profile.already_current);
    assert_eq!(profile.generation, rotated.generation);
    assert_eq!(u128::from(profile.elapsed_nanos), same_cut.pause_nanos);
    assert!(profile.phases.candidate.is_none() && profile.phases.publish_nanos.is_none());
    assert!(profile.phases.prepare_nanos <= profile.elapsed_nanos);

    success(store.submit(&id(PRODUCER), 2, request()));
    disk.free_space(0);
    assert!(matches!(store.checkpoint(), CheckpointOutcome::Rejected(_)));
    assert_eq!(store.last_checkpoint_profile(), Some(&profile));
    disk.free_space(u64::MAX);
    disk.fail_at(disk.trace().len());
    assert!(matches!(store.checkpoint(), CheckpointOutcome::Unknown(_)));
    assert_eq!(store.last_checkpoint_profile(), Some(&profile));
    drop(store);
    disk.crash();
    let reopened = EngineStore::open_with_fs(disk, options()).unwrap();
    assert!(reopened.last_checkpoint_profile().is_none());
    assert_cut(&reopened);
}

#[test]
fn commit_and_byte_thresholds_rotate_at_exact_boundary_before_the_next_accepted_request() {
    for threshold in ["commits", "bytes", "disabled", "above_bytes"] {
        let (disk, store) = prepared();
        let bytes = disk.files()[&StorageFile::Wal(1).relative()].len() as u64;
        drop(store);
        let mut config = options();
        match threshold {
            "commits" => config.checkpoint_commits = OLD_COMMIT,
            "bytes" => config.checkpoint_wal_bytes = bytes,
            "above_bytes" => config.checkpoint_wal_bytes = bytes + 1,
            _ => {}
        }
        let mut store = EngineStore::open_with_fs(disk.clone(), config).unwrap();
        success(store.submit(&id(PRODUCER), 2, request()));
        assert_cut(&store);
        let current = reference(&disk);
        if matches!(threshold, "commits" | "bytes") {
            assert_eq!(current.checkpoint.commit.get(), OLD_COMMIT);
            assert_eq!(current.wal.generation.get(), 2);
            let profile = store.last_checkpoint_profile().unwrap();
            assert_eq!(profile.trigger, CheckpointTrigger::Automatic);
            assert_eq!(profile.cut, OLD_COMMIT);
            assert_eq!(profile.generation, 2);
        } else {
            assert_eq!(current.checkpoint.commit.get(), 0);
            assert!(store.last_checkpoint_profile().is_none());
        }
    }
}
#[test]
fn soft_wal_ceiling_rotates_and_keeps_the_prepared_candidate_valid_at_the_same_root() {
    let (disk, store) = prepared();
    let bytes = disk.files()[&StorageFile::Wal(1).relative()].len() as u64;
    drop(store);
    let mut store = EngineStore::open_with_fs(
        disk.clone(),
        StoreOptions {
            max_wal_bytes: bytes,
            ..options()
        },
    )
    .unwrap();
    success(store.submit(&id(PRODUCER), 2, request()));
    assert_cut(&store);
    assert_eq!(reference(&disk).checkpoint.commit.get(), OLD_COMMIT);
    assert!(disk.files()[&StorageFile::Wal(2).relative()].len() as u64 <= bytes);
}
#[test]
fn exact_retry_and_semantic_or_payload_rejection_precede_all_maintenance_io() {
    let (disk, mut store) = prepared();
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    let mut store = EngineStore::open_with_fs(
        disk.clone(),
        StoreOptions {
            checkpoint_commits: 1,
            max_payload_bytes: 1,
            ..options()
        },
    )
    .unwrap();
    disk.free_space(0);
    let before = disk.trace();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 2, request())).commit(),
        NEW_COMMIT
    );
    let body = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![],
    };
    assert!(matches!(
        store.submit(&id(PRODUCER), 4, body.clone()),
        CommitOutcome::Rejected(_)
    ));
    assert!(
        matches!(store.submit(&id(PRODUCER), 3, body), CommitOutcome::Rejected(error) if error.code == "FRAME_LIMIT")
    );
    assert_eq!(disk.trace(), before);
}
#[test]
fn advisory_capacity_reserves_exact_candidate_checkpoint_plus_largest_permitted_frame() {
    let (disk, store) = prepared();
    drop(store);
    let config = StoreOptions {
        minimum_free_bytes: 0,
        max_payload_bytes: 4096,
        ..options()
    };
    let mut baseline = EngineStore::open_with_fs(disk, config.clone()).unwrap();
    let observed = Arc::new(Mutex::new(None));
    let seen = observed.clone();
    baseline.set_observer(move |point, state| {
        if point == CommitPoint::Published {
            *seen.lock().unwrap() = Some(
                measure_checkpoint(&id(INSTANCE), state, CheckpointBudget::default()).unwrap(),
            );
        }
    });
    success(baseline.submit(&id(PRODUCER), 2, request()));
    let size = observed.lock().unwrap().as_ref().unwrap().bytes;
    for extra in [0, 1] {
        let (disk, store) = prepared();
        drop(store);
        let mut store = EngineStore::open_with_fs(disk.clone(), config.clone()).unwrap();
        disk.free_space(size + 4096 + 96 - extra);
        let before = disk.files();
        let outcome = store.submit(&id(PRODUCER), 2, request());
        if extra == 0 {
            success(outcome);
            assert_cut(&store);
        } else {
            assert!(
                matches!(outcome, CommitOutcome::Rejected(error) if error.code == "DISK_BUDGET_EXCEEDED")
            );
            assert_eq!(disk.files(), before);
        }
    }
}
#[test]
fn later_checkpoints_retire_only_the_bound_old_generation_after_new_manifest_root_sync() {
    let (disk, mut store) = prepared();
    completed(store.checkpoint());
    success(store.submit(&id(PRODUCER), 2, request()));
    let before = disk.trace().len();
    let report = completed(store.checkpoint());
    assert_eq!(report.retired_files, 2);
    assert!(
        store
            .last_checkpoint_profile()
            .unwrap()
            .phases
            .retire_nanos
            .is_some()
    );
    let files = disk.files();
    assert!(!files.contains_key(&StorageFile::Checkpoint(0).relative()));
    assert!(!files.contains_key(&StorageFile::Wal(1).relative()));
    for role in [
        StorageFile::Checkpoint(OLD_COMMIT),
        StorageFile::Wal(2),
        StorageFile::Checkpoint(NEW_COMMIT),
        StorageFile::Wal(3),
    ] {
        assert!(files.contains_key(&role.relative()));
    }
    let trace = &disk.trace()[before..];
    let root = trace
        .iter()
        .position(|point| point == "after:sync-dir:Root")
        .unwrap();
    let unlink = trace
        .iter()
        .position(|point| point.starts_with("before:remove:"))
        .unwrap();
    assert!(root < unlink);
}

#[test]
fn uncertain_automatic_checkpoint_is_rejected_as_not_appended_and_retry_after_recovery_advances_once()
 {
    let (disk, store) = prepared();
    drop(store);
    let config = StoreOptions {
        checkpoint_commits: 1,
        ..options()
    };
    let mut store = EngineStore::open_with_fs(disk.clone(), config.clone()).unwrap();
    let start = disk.trace().len();
    success(store.submit(&id(PRODUCER), 2, request()));
    let trace = disk.trace()[start..].to_vec();
    let cuts = trace
        .iter()
        .enumerate()
        .filter(|(_, point)| {
            point.starts_with("before:write:checkpoints/")
                || point.starts_with("after:rename:ManifestAttempt")
                || point.as_str() == "after:sync-dir:Root"
        })
        .map(|(cut, _)| cut)
        .collect::<Vec<_>>();
    assert!(cuts.len() >= 3);
    for cut in cuts {
        let (disk, store) = prepared();
        drop(store);
        let mut store = EngineStore::open_with_fs(disk.clone(), config.clone()).unwrap();
        disk.fail_at(disk.trace().len() + cut);
        assert!(
            matches!(store.submit(&id(PRODUCER), 2, request()), CommitOutcome::Rejected(error) if error.code == "CHECKPOINT_MAINTENANCE_FAILED" && error.message.contains("not appended"))
        );
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
        assert_cut(&store);
        drop(store);
        disk.crash();
        let mut store = EngineStore::open_with_fs(disk.clone(), options()).unwrap();
        assert_eq!(store.published_commit(), OLD_COMMIT);
        assert_eq!(
            success(store.submit(&id(PRODUCER), 2, request())).commit(),
            NEW_COMMIT
        );
        assert_cut(&store);
    }
}

fn before_retire() -> (ModelFs, EngineStore<ModelFs>) {
    let (disk, mut store) = prepared();
    completed(store.checkpoint());
    success(store.submit(&id(PRODUCER), 2, request()));
    (disk, store)
}
#[test]
fn each_retirement_unlink_and_directory_sync_failure_preserves_current_and_previous_then_progresses()
 {
    let (disk, mut store) = before_retire();
    let start = disk.trace().len();
    completed(store.checkpoint());
    let trace = disk.trace()[start..].to_vec();
    let first = trace
        .iter()
        .position(|point| point.starts_with("before:remove:"))
        .unwrap();
    let cuts = trace
        .iter()
        .enumerate()
        .filter(|(i, point)| {
            *i >= first && (point.contains(":remove:") || point.contains(":sync-dir:"))
        })
        .map(|(i, _)| i)
        .collect::<Vec<_>>();
    assert_eq!(cuts.len(), 8);
    for cut in cuts {
        let (disk, mut store) = before_retire();
        let last_success = store.last_checkpoint_profile().unwrap().clone();
        disk.fail_at(disk.trace().len() + cut);
        assert!(matches!(store.checkpoint(), CheckpointOutcome::Unknown(_)));
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
        assert_eq!(
            store.checkpoint_generation().checkpoint.commit.get(),
            NEW_COMMIT
        );
        assert_eq!(store.last_checkpoint_profile(), Some(&last_success));
        drop(store);
        disk.crash();
        let mut store = EngineStore::open_with_fs(disk.clone(), options()).unwrap();
        assert_cut(&store);
        for role in [
            StorageFile::Checkpoint(OLD_COMMIT),
            StorageFile::Wal(2),
            StorageFile::Checkpoint(NEW_COMMIT),
            StorageFile::Wal(3),
        ] {
            assert!(
                disk.files().contains_key(&role.relative()),
                "deleted referenced {role:?} at {cut}"
            );
        }
        let before = disk.trace();
        success(store.submit(&id(PRODUCER), 2, request()));
        assert_eq!(disk.trace(), before);
        let bases = store.base_snapshot().unwrap();
        success(store.submit(
            &id(PRODUCER),
            3,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations: vec![],
            },
        ));
        assert_eq!(store.published_commit(), 8);
        assert_eq!(store.base_snapshot().unwrap(), bases);
        completed(store.checkpoint());
        for role in [
            StorageFile::Checkpoint(NEW_COMMIT),
            StorageFile::Wal(3),
            StorageFile::Checkpoint(8),
            StorageFile::Wal(4),
        ] {
            assert!(disk.files().contains_key(&role.relative()));
        }
    }
}

#[test]
fn corrupt_retirement_candidates_are_preserved_before_any_unlink() {
    use rowvane_core::journal::JournalIo;
    use std::io::{Seek, SeekFrom, Write};
    for role in [StorageFile::Checkpoint(0), StorageFile::Wal(1)] {
        let (disk, mut store) = before_retire();
        let mut adapter = disk.clone();
        let mut file = adapter.open_file(role).unwrap();
        file.seek(SeekFrom::Start(if matches!(role, StorageFile::Wal(_)) {
            300
        } else {
            100
        }))
        .unwrap();
        file.write_all(b"!").unwrap();
        file.sync_all().unwrap();
        drop(file);
        let before = disk.files();
        assert!(matches!(store.checkpoint(), CheckpointOutcome::Unknown(_)));
        for role in [StorageFile::Checkpoint(0), StorageFile::Wal(1)] {
            assert_eq!(disk.files()[&role.relative()], before[&role.relative()]);
        }
        drop(store);
        disk.crash();
        let store = EngineStore::open_with_fs(disk.clone(), options()).unwrap();
        assert_cut(&store);
        assert!(
            disk.files()
                .contains_key(&StorageFile::Checkpoint(0).relative())
        );
    }
}

#[test]
fn native_retirement_preserves_unknown_symlinks_and_unbound_orphans_with_non_utf8_on_linux() {
    use std::{
        ffi::OsString,
        fs,
        os::unix::{ffi::OsStringExt, fs::symlink},
    };
    let temp = Temp::new();
    let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), options()).unwrap();
    populate(&mut store);
    completed(store.checkpoint());
    success(store.submit(&id(PRODUCER), 2, request()));
    let opaque = OsString::from_vec(vec![b'x', 255]);
    assert!(StorageFile::recognize(StorageDir::Checkpoints, &opaque).is_none());
    let unknown = temp.0.join("checkpoints").join("opaque-diagnostic");
    fs::write(&unknown, b"opaque diagnostic").unwrap();
    // This APFS host rejects invalid UTF8 with EILSEQ outside the sandbox.
    // Linux must exercise a real opaque filename, without silently skipping it.
    #[cfg(target_os = "linux")]
    let non_utf8 = temp.0.join("checkpoints").join(opaque);
    #[cfg(target_os = "linux")]
    fs::write(&non_utf8, b"opaque bytes").unwrap();
    let orphan = temp.0.join(StorageFile::Wal(999).relative());
    fs::write(&orphan, b"unbound future generation").unwrap();
    let link = temp.0.join(StorageFile::Checkpoint(5).relative());
    symlink(&orphan, &link).unwrap();
    assert_eq!(completed(store.checkpoint()).retired_files, 2);
    assert_eq!(fs::read(&unknown).unwrap(), b"opaque diagnostic");
    #[cfg(target_os = "linux")]
    assert_eq!(fs::read(&non_utf8).unwrap(), b"opaque bytes");
    assert_eq!(fs::read(&orphan).unwrap(), b"unbound future generation");
    assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
    assert_cut(&store);
}

#[test]
fn bounded_native_inventory_refuses_before_deleting_and_reopen_preserves_the_new_authority() {
    use std::fs;
    let temp = Temp::new();
    let config = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_staged_bytes: 262144,
            ..Default::default()
        },
        ..options()
    };
    let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), config).unwrap();
    populate(&mut store);
    completed(store.checkpoint());
    success(store.submit(&id(PRODUCER), 2, request()));
    for n in 0..260 {
        fs::write(
            temp.0.join("checkpoints").join(format!("unknown-{n}")),
            b"preserve",
        )
        .unwrap();
    }
    assert!(
        matches!(store.checkpoint(), CheckpointOutcome::Unknown(error) if error.code == "CHECKPOINT_RESOURCE_LIMIT")
    );
    assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
    assert!(temp.0.join(StorageFile::Checkpoint(0).relative()).exists());
    drop(store);
    let store = EngineStore::open(&temp.0, options()).unwrap();
    assert_cut(&store);
}
