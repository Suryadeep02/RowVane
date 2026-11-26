mod crash_support;
#[allow(dead_code)]
mod oracle_support;
mod storage_support;
use crash_support::*;
use rowvane_core::storage::*;
use storage_support::ModelFs;
fn completed(outcome: CheckpointOutcome) {
    assert!(
        matches!(outcome, CheckpointOutcome::Completed(_)),
        "{outcome:?}"
    );
}
fn ready(disk: &ModelFs, retirement: bool, short: bool) -> EngineStore<ModelFs> {
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    populate(&mut store);
    if retirement {
        completed(store.checkpoint());
        success(store.submit(&id(PRODUCER), 2, request()));
    }
    if short {
        disk.short_writes(31);
    }
    store
}
fn preserve_failure(disk: &ModelFs, seed: &str, message: &str) -> ! {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/checkpoint-artifacts");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join(format!("model-failure-{seed}.json")), serde_json::to_vec_pretty(&serde_json::json!({"seed":seed,"message":message,"trace":disk.trace(),"visible_files":disk.files()})).unwrap()).unwrap();
    panic!(
        "checkpoint model seed {seed}: {message}; preserved {}",
        path.display()
    );
}
#[test]
fn all_checkpoint_and_retirement_io_crash_cuts_keep_acknowledged_state_and_exact_retry() {
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    let mut profiles = Vec::new();
    for retirement in [false, true] {
        for short in [false, true] {
            let baseline = ModelFs::new();
            let mut store = ready(&baseline, retirement, short);
            let start = baseline.trace().len();
            completed(store.checkpoint());
            let trace = baseline.trace()[start..].to_vec();
            drop(store);
            baseline.crash();
            let completed_store =
                EngineStore::open_with_fs(baseline, StoreOptions::default()).unwrap();
            assert_eq!(completed_store.recovery_report().replayed_frames, 0);
            assert_oracle(&completed_store, &mut oracle);
            for (cut, point) in trace.iter().enumerate() {
                let seed = format!("cp-v1-retire{retirement}-short{short}-cut{cut}");
                eprintln!("checkpoint model seed {seed}: {point}");
                let disk = ModelFs::new();
                let mut store = ready(&disk, retirement, short);
                // This record is independent of engine/disk publication state.
                let acknowledged = if retirement { NEW_COMMIT } else { OLD_COMMIT };
                disk.fail_at(disk.trace().len() + cut);
                let result = store.checkpoint();
                let checkpoint_acknowledged = matches!(result, CheckpointOutcome::Completed(_));
                assert_eq!(store.published_commit(), acknowledged, "{seed}: {point}");
                drop(store);
                disk.crash();
                let mut recovered =
                    match EngineStore::open_with_fs(disk.clone(), StoreOptions::default()) {
                        Ok(store) => store,
                        Err(error) => preserve_failure(
                            &disk,
                            &seed,
                            &format!("{point}: startup {}", error.code),
                        ),
                    };
                if recovered.published_commit() != acknowledged {
                    preserve_failure(&disk, &seed, "acknowledged cut changed");
                }
                assert_oracle(&recovered, &mut oracle);
                let files = disk.files();
                let manifest = decode_metadata(&files["MANIFEST"], MetadataKind::Manifest).unwrap();
                let (checkpoint_cut, previous) = match manifest {
                    MetadataRecord::Manifest(p) => (p.checkpoint.commit.get(), None),
                    MetadataRecord::ManifestV2(p) => (p.checkpoint.commit.get(), p.previous),
                    MetadataRecord::ManifestV3(p) => (
                        p.checkpoint.commit.get(),
                        p.previous.map(|previous| previous.generation),
                    ),
                    _ => unreachable!(),
                };
                if checkpoint_acknowledged {
                    assert_eq!(checkpoint_cut, acknowledged, "{seed}");
                }
                if let Some(previous) = previous {
                    assert!(
                        files.contains_key(
                            &StorageFile::Checkpoint(previous.checkpoint.commit.get()).relative()
                        ),
                        "{seed}"
                    );
                    assert!(
                        files.contains_key(
                            &StorageFile::Wal(previous.wal.generation.get()).relative()
                        ),
                        "{seed}"
                    );
                }
                if retirement {
                    let before = disk.trace();
                    assert_eq!(
                        success(recovered.submit(&id(PRODUCER), 2, request())).commit(),
                        NEW_COMMIT
                    );
                    assert_eq!(disk.trace(), before, "{seed}");
                } else {
                    success(recovered.submit(&id(PRODUCER), 2, request()));
                }
                assert_oracle(&recovered, &mut oracle);
                // A further published generation demonstrates progress after
                // faults stop, including preserved partial/orphan filenames.
                completed(recovered.checkpoint());
                drop(recovered);
                let reopened =
                    EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
                assert_oracle(&reopened, &mut oracle);
            }
            profiles.push(serde_json::json!({"retirement":retirement,"short_write_bytes":if short {Some(31)} else {None},"before_after_cuts":trace.len(),"acknowledged_cut":if retirement {NEW_COMMIT} else {OLD_COMMIT},"oracle":"match"}));
        }
    }
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/checkpoint-artifacts");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join(format!("model-{}.json", std::process::id())),
        serde_json::to_vec_pretty(&profiles).unwrap(),
    )
    .unwrap();
    eprintln!(
        "checkpoint modeled persistence profiles: {}",
        serde_json::to_string(&profiles).unwrap()
    );
}
