use super::*;
use crate::{
    durable::{Id, RegistrationDefinition},
    privacy::WorkspaceKey,
    storage_model::ModelFs,
};
use std::sync::Arc;

#[test]
fn bulk_rust_submissions_keep_encrypted_wal_payloads_and_replay() {
    use crate::{
        DataType, Identifier, Value,
        database::Mutation,
        durable::{Request, StoredColumn, TableDefinition},
    };
    let disk = ModelFs::new();
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let id = |number| Id::new(&format!("88000000-0000-4000-8000-{number:012x}")).unwrap();
    let table = id(2);
    let mut engine = EngineStore::initialize_with_fs(disk.clone(), id(1), options.clone()).unwrap();
    assert!(matches!(
        engine.create_table(
            table.clone(),
            TableDefinition {
                name: Identifier::new("revision_fixture", false).unwrap(),
                primary_key_column_id: id(3),
                columns: vec![StoredColumn {
                    column_id: id(3),
                    name: Identifier::new("id", false).unwrap(),
                    data_type: DataType::Text,
                    nullable: false
                }],
            }
        ),
        CommitOutcome::Committed(_)
    ));
    for producer in [id(4), id(5)] {
        assert!(matches!(
            engine.register_producer(
                producer,
                RegistrationDefinition {
                    label: "test writer".into()
                }
            ),
            CommitOutcome::Committed(_)
        ));
    }
    let marker = "private bulk request marker";
    let requests = |_: &EngineStore<ModelFs>, index: usize| {
        Ok(GroupSubmission {
            origin: GroupOrigin::Producer(id(4 + index as u64)),
            sequence: 1,
            request: Request {
                expected_commit: None,
                schema_versions: Default::default(),
                operations: vec![Mutation::Upsert {
                    table_id: table.as_str().into(),
                    row: vec![Value::Text(Some(format!("{marker} {index}")))],
                }],
            },
        })
    };
    let outcomes = engine.submit_group(2, requests, |_, _, _, _| {});
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CommitOutcome::Committed(_))),
        "{outcomes:?}"
    );
    drop(engine);
    disk.crash();
    assert!(!disk.files().values().any(|bytes| {
        bytes
            .windows(marker.len())
            .any(|part| part == marker.as_bytes())
    }));
    let engine = EngineStore::open_with_fs(disk, options).unwrap();
    assert_eq!(engine.published_commit(), 5);
}

#[test]
fn explicit_history_compaction_retires_the_sealed_generation_and_preserves_retry() {
    let disk = ModelFs::new();
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let definition = RegistrationDefinition {
        label: "writer".into(),
    };
    let mut engine =
        EngineStore::initialize_with_fs(disk.clone(), instance, options.clone()).unwrap();
    let CommitOutcome::Committed(receipt) =
        engine.register_producer(producer.clone(), definition.clone())
    else {
        panic!("registration must commit");
    };
    let old = engine.checkpoint_generation();
    let outcome = engine.compact_history();
    let CheckpointOutcome::Completed(report) = outcome else {
        panic!("compaction failed: {outcome:?}");
    };
    assert_eq!(report.cut, receipt.commit());
    assert_eq!(report.retired_files, 2);
    assert!(engine.directory.metadata.previous().is_none());
    assert!(
        !disk
            .files()
            .contains_key(&StorageFile::Checkpoint(old.checkpoint.commit.get()).relative())
    );
    assert!(
        !disk
            .files()
            .contains_key(&StorageFile::Wal(old.wal.generation.get()).relative())
    );
    drop(engine);
    disk.crash();
    let mut source = ColdSource::open_with_fs_key(
        disk.clone(),
        options.limits.clone(),
        options.workspace_key.clone(),
    )
    .unwrap();
    let usage = source.retention_inventory().unwrap();
    assert_eq!(usage.active_checkpoint.files, 1);
    assert_eq!(usage.active_wal.files, 1);
    assert_eq!(usage.previous_recovery.files, 0);
    assert_eq!(usage.unreferenced_history.files, 0);
    drop(source);
    let mut reopened = EngineStore::open_with_fs(disk, options).unwrap();
    assert!(
        matches!(reopened.register_producer(producer, definition), CommitOutcome::Committed(retry) if retry == receipt)
    );
    assert!(
        matches!(reopened.compact_history(), CheckpointOutcome::Completed(report) if report.already_current && report.retired_files == 0)
    );
}

#[test]
fn every_interrupted_history_compaction_keeps_the_published_cut_and_retry() {
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let definition = RegistrationDefinition {
        label: "writer".into(),
    };
    let seed = ModelFs::new();
    let mut engine =
        EngineStore::initialize_with_fs(seed.clone(), instance, options.clone()).unwrap();
    let CommitOutcome::Committed(receipt) =
        engine.register_producer(producer.clone(), definition.clone())
    else {
        panic!("registration must commit");
    };
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(engine);
    seed.crash();

    let disk = seed.fork();
    let mut engine = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    let start = disk.trace().len();
    assert!(matches!(
        engine.compact_history(),
        CheckpointOutcome::Completed(_)
    ));
    let trace = disk.trace()[start..].to_vec();
    assert!(trace.iter().any(|point| point.contains("remove:")));
    for (step, point) in trace.iter().enumerate() {
        let disk = seed.fork();
        let mut engine = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
        disk.fail_at(disk.trace().len() + step);
        let _ = engine.compact_history();
        drop(engine);
        disk.crash();
        let mut engine = EngineStore::open_with_fs(disk, options.clone())
            .unwrap_or_else(|error| panic!("compaction cut {step} {point}: {error:?}"));
        assert_eq!(
            engine.published_commit(),
            receipt.commit(),
            "step {step} {point}"
        );
        assert!(
            matches!(engine.register_producer(producer.clone(), definition.clone()), CommitOutcome::Committed(retry) if retry == receipt),
            "step {step} {point}"
        );
    }
}

#[test]
fn rotation_publishes_a_new_key_and_generation_at_an_existing_checkpoint_cut() {
    let disk = ModelFs::new();
    let key = Arc::new(WorkspaceKey::generate().unwrap());
    let options = StoreOptions {
        workspace_key: Some(Arc::clone(&key)),
        ..StoreOptions::default()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let definition = RegistrationDefinition {
        label: "rotate this marker".into(),
    };
    let mut engine =
        EngineStore::initialize_with_fs(disk.clone(), instance, options.clone()).unwrap();
    let CommitOutcome::Committed(receipt) =
        engine.register_producer(producer.clone(), definition.clone())
    else {
        panic!("registration must commit");
    };
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    let old = engine.checkpoint_generation();
    let new_key = Arc::new(key.generate_replacement().unwrap());
    assert_ne!(new_key.id(), key.id());
    let result = engine.rotate_key(Arc::clone(&new_key));
    assert!(
        matches!(result, CheckpointOutcome::Completed(ref report) if report.cut == receipt.commit()),
        "{result:?}"
    );
    let new = engine.checkpoint_generation();
    assert_ne!(old.checkpoint.file, new.checkpoint.file);
    assert_ne!(old.checkpoint.sha256, new.checkpoint.sha256);
    assert!(new.wal.generation > old.wal.generation);
    drop(engine);
    disk.crash();
    assert_eq!(
        EngineStore::open_with_fs(disk.clone(), options.clone())
            .err()
            .unwrap()
            .code,
        "KEY_AUTHENTICATION"
    );
    let mut engine = EngineStore::open_with_fs(
        disk,
        StoreOptions {
            workspace_key: Some(new_key),
            ..options
        },
    )
    .unwrap();
    assert!(
        matches!(engine.register_producer(producer, definition), CommitOutcome::Committed(retry) if retry == receipt)
    );
}

#[test]
fn interrupted_key_rotation_reopens_with_exactly_one_key_at_every_storage_boundary() {
    use crate::limits::Limits;
    let seed = ModelFs::new();
    let key = Arc::new(WorkspaceKey::generate().unwrap());
    let replacement = Arc::new(key.generate_replacement().unwrap());
    let options = StoreOptions {
        workspace_key: Some(Arc::clone(&key)),
        ..StoreOptions::default()
    };
    let updated = StoreOptions {
        workspace_key: Some(Arc::clone(&replacement)),
        ..options.clone()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let definition = RegistrationDefinition {
        label: "rotation crash writer".into(),
    };
    let mut engine =
        EngineStore::initialize_with_fs(seed.clone(), instance, options.clone()).unwrap();
    let CommitOutcome::Committed(receipt) =
        engine.register_producer(producer.clone(), definition.clone())
    else {
        panic!("registration must commit");
    };
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    let previous = engine.checkpoint_generation();
    drop(engine);
    seed.crash();
    let disk = seed.fork();
    let mut engine = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
    let start = disk.trace().len();
    assert!(matches!(
        engine.rotate_key(Arc::clone(&replacement)),
        CheckpointOutcome::Completed(_)
    ));
    let trace = disk.trace()[start..].to_vec();
    assert!(trace.iter().any(|point| point.contains("remove:")));
    eprintln!(
        "rotation fixture key-roll-v1 storage boundaries: {}",
        trace.len()
    );
    for (step, point) in trace.iter().enumerate() {
        let disk = seed.fork();
        let mut engine = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
        disk.fail_at(disk.trace().len() + step);
        let _ = engine.rotate_key(Arc::clone(&replacement));
        drop(engine);
        disk.crash();
        let accepts = |candidate| match ColdSource::open_with_fs_key(
            disk.clone(),
            Limits::default(),
            Some(candidate),
        ) {
            Ok(source) => {
                assert_eq!(
                    source.report().commit,
                    receipt.commit(),
                    "key-roll-v1 cut {step} {point}"
                );
                true
            }
            Err(error) => {
                assert_eq!(
                    error.code, "KEY_AUTHENTICATION",
                    "key-roll-v1 cut {step} {point}"
                );
                false
            }
        };
        let old = accepts(Arc::clone(&key));
        let new = accepts(Arc::clone(&replacement));
        assert_ne!(old, new, "key-roll-v1 cut {step} {point}");
        let mut engine = EngineStore::open_with_fs(
            disk.clone(),
            if new {
                updated.clone()
            } else {
                options.clone()
            },
        )
        .unwrap();
        assert!(
            matches!(engine.register_producer(producer.clone(), definition.clone()), CommitOutcome::Committed(retry) if retry == receipt),
            "key-roll-v1 cut {step} {point}"
        );
        if new {
            assert!(
                matches!(engine.compact_history(), CheckpointOutcome::Completed(_)),
                "key-roll-v1 retry {step} {point}"
            );
            for file in [
                previous
                    .checkpoint
                    .storage_file(previous.wal.generation.get())
                    .unwrap(),
                StorageFile::Wal(previous.wal.generation.get()),
            ] {
                assert!(
                    !disk.files().contains_key(&file.relative()),
                    "key-roll-v1 retained retired generation after retry {step} {point}"
                );
            }
        }
    }
}

#[test]
fn encrypted_workspace_refuses_a_rechecksummed_manifest_that_discards_recovery_history() {
    use crate::journal::JournalIo;
    use std::io::{Seek, SeekFrom, Write};
    let mut disk = ModelFs::new();
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let mut engine =
        EngineStore::initialize_with_fs(disk.clone(), instance, options.clone()).unwrap();
    assert!(matches!(
        engine.register_producer(
            producer,
            RegistrationDefinition {
                label: "manifest fixture".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    let current = engine.directory.metadata.current();
    let forged = MetadataRecord::ManifestV3(SealedCheckpointManifest {
        format_version: crate::durable::DecimalU64::new(3),
        semantic_version: crate::durable::DecimalU64::new(1),
        instance_id: engine.instance_id().clone(),
        checkpoint: current.checkpoint,
        wal: current.wal,
        previous: None,
        retiring: Vec::new(),
        exhausted: false,
    });
    drop(engine);
    let bytes = encode_metadata(&forged).unwrap();
    let mut file = disk.open_file(StorageFile::Manifest).unwrap();
    file.set_len(0).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let before = disk.files();
    let error = EngineStore::open_with_fs(disk.clone(), options)
        .err()
        .unwrap();
    assert_eq!(error.code, "KEY_AUTHENTICATION");
    assert_eq!(disk.files(), before);
}

#[cfg(unix)]
#[test]
fn encrypted_backup_stays_ciphertext_and_restore_requires_its_key() {
    use std::{fs, os::unix::fs::DirBuilderExt, path::PathBuf};
    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
    }
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).unwrap();
    let root = Fixture(std::env::temp_dir().join(format!(
        "rowvane-encrypted-{:032x}",
        u128::from_le_bytes(nonce)
    )));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let data = root.0.join("data");
    let mut engine = EngineStore::initialize(&data, instance, options.clone()).unwrap();
    let marker = "encrypted backup fixture marker";
    assert!(matches!(
        engine.register_producer(
            producer,
            RegistrationDefinition {
                label: marker.into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        engine.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(engine);
    let package = root.0.join("package");
    let limits = BackupLimits::default();
    let report = ColdSource::open_with_options(&data, &options)
        .unwrap()
        .backup_to(&package, limits.clone())
        .unwrap();
    assert_eq!(report.commit, 1);
    let checkpoint = package
        .join("data")
        .join(StorageFile::Checkpoint(1).relative());
    let bytes = fs::read(checkpoint).unwrap();
    assert!(
        !bytes
            .windows(marker.len())
            .any(|part| part == marker.as_bytes())
    );
    let restored = root.0.join("restored");
    let error =
        restore_backup(&package, &restored, StoreOptions::default(), limits.clone()).unwrap_err();
    assert_eq!(error.code, "KEY_REQUIRED");
    assert!(!restored.exists());
    assert_eq!(
        verify_backup_with_options(&package, &options, limits.clone()).unwrap(),
        report
    );
    assert!(
        restore_backup(&package, &restored, options.clone(), limits)
            .unwrap()
            .reconciliation_required
    );
    let engine = EngineStore::open(&restored, options).unwrap();
    assert_eq!(engine.lifecycle(), StoreLifecycle::ReconciliationRequired);
    assert_eq!(engine.published_commit(), 1);
}

#[test]
fn encrypted_wal_requires_a_key_and_reopens_without_the_fixture_in_plaintext() {
    let disk = ModelFs::new();
    let options = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        checkpoint_commits: 1,
        ..StoreOptions::default()
    };
    let instance = Id::new("88000000-0000-4000-8000-000000000001").unwrap();
    let producer = Id::new("88000000-0000-4000-8000-000000000002").unwrap();
    let mut engine =
        EngineStore::initialize_with_fs(disk.clone(), instance, options.clone()).unwrap();
    let sentinel = "encryption wall marker for direct writer";
    let definition = RegistrationDefinition {
        label: sentinel.into(),
    };
    let CommitOutcome::Committed(receipt) =
        engine.register_producer(producer.clone(), definition.clone())
    else {
        panic!("encrypted registration must commit");
    };
    let checkpoint = engine.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    let tail = Id::new("88000000-0000-4000-8000-000000000003").unwrap();
    assert!(matches!(
        engine.register_producer(
            tail,
            RegistrationDefinition {
                label: format!("{sentinel} tail")
            }
        ),
        CommitOutcome::Committed(_)
    ));
    let next = Id::new("88000000-0000-4000-8000-000000000004").unwrap();
    let before = engine.checkpoint_generation().wal.generation.get();
    assert!(matches!(
        engine.register_producer(
            next,
            RegistrationDefinition {
                label: format!("{sentinel} third")
            }
        ),
        CommitOutcome::Committed(_)
    ));
    let writer_generation = engine.checkpoint_generation().wal.generation.get();
    assert!(writer_generation > before);
    drop(engine);
    disk.crash();
    for (name, bytes) in disk.files() {
        assert!(
            !bytes
                .windows(sentinel.len())
                .any(|part| part == sentinel.as_bytes()),
            "{name}"
        );
    }
    assert_eq!(
        EngineStore::open_with_fs(disk.clone(), StoreOptions::default())
            .err()
            .unwrap()
            .code,
        "KEY_REQUIRED",
    );
    let wrong = StoreOptions {
        workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    assert_eq!(
        EngineStore::open_with_fs(disk.clone(), wrong)
            .err()
            .unwrap()
            .code,
        "KEY_AUTHENTICATION",
    );
    let mut engine = EngineStore::open_with_fs(disk, options).unwrap();
    assert!(
        matches!(engine.register_producer(producer, definition), CommitOutcome::Committed(retry) if retry == receipt)
    );
    assert_eq!(engine.published_commit(), receipt.commit() + 2);
    assert!(engine.checkpoint_generation().wal.generation.get() > writer_generation);
}

#[test]
fn encrypted_disk_mode_keeps_segments_and_their_recovery_graph_encrypted() {
    disk_compaction_preserves_rows(true);
}

#[test]
fn plaintext_disk_compaction_removes_superseded_row_bytes() {
    disk_compaction_preserves_rows(false);
}

fn disk_compaction_preserves_rows(encrypted: bool) {
    use crate::{
        DataType, Identifier, Value,
        database::Mutation,
        durable::{Request, StoredColumn, TableDefinition},
    };
    let disk = ModelFs::new();
    let key = encrypted.then(|| Arc::new(WorkspaceKey::generate().unwrap()));
    let mut options = StoreOptions {
        disk_state: true,
        workspace_key: key.clone(),
        ..StoreOptions::default()
    };
    let id = |number| Id::new(&format!("88000000-0000-4000-8000-{number:012x}")).unwrap();
    let name = |text| Identifier::new(text, false).unwrap();
    let table = id(2);
    let writer = id(3);
    let mut engine = EngineStore::initialize_with_fs(disk.clone(), id(1), options.clone()).unwrap();
    assert!(matches!(
        engine.create_table(
            table.clone(),
            TableDefinition {
                name: name("facts"),
                primary_key_column_id: id(4),
                columns: vec![
                    StoredColumn {
                        column_id: id(4),
                        name: name("id"),
                        data_type: DataType::Int64,
                        nullable: false
                    },
                    StoredColumn {
                        column_id: id(5),
                        name: name("private"),
                        data_type: DataType::Text,
                        nullable: false
                    },
                ],
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        engine.register_producer(
            writer.clone(),
            RegistrationDefinition {
                label: "fixture writer".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    let marker = "combined privacy fixture record";
    let removed = "deleted fixture row retained in history";
    for (index, operations) in [
        vec![
            Mutation::Upsert {
                table_id: table.as_str().into(),
                row: vec![
                    Value::Int64(Some(1)),
                    Value::Text(Some(format!("{marker} 1"))),
                ],
            },
            Mutation::Upsert {
                table_id: table.as_str().into(),
                row: vec![Value::Int64(Some(2)), Value::Text(Some(removed.into()))],
            },
        ],
        vec![Mutation::Upsert {
            table_id: table.as_str().into(),
            row: vec![
                Value::Int64(Some(1)),
                Value::Text(Some(format!("{marker} 2"))),
            ],
        }],
        vec![Mutation::Delete {
            table_id: table.as_str().into(),
            key: Value::Int64(Some(2)),
        }],
    ]
    .into_iter()
    .enumerate()
    {
        let request = Request {
            expected_commit: None,
            schema_versions: Default::default(),
            operations,
        };
        let outcome = engine.submit(&writer, index as u64 + 1, request);
        assert!(
            matches!(outcome, CommitOutcome::Committed(_)),
            "{outcome:?}"
        );
    }
    let checkpoint = engine.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    let old_pin = engine.pin_base_rows(&table).unwrap();
    if let Some(key) = key {
        let replacement = Arc::new(key.generate_replacement().unwrap());
        let outcome = engine.rotate_key(Arc::clone(&replacement));
        assert!(
            matches!(outcome, CheckpointOutcome::Completed(_)),
            "{outcome:?}"
        );
        let mut count = 0;
        engine
            .visit_pinned_base(&old_pin, |_| {
                count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 1);
        options.workspace_key = Some(replacement);
    } else {
        assert!(disk.files().values().any(|bytes| {
            bytes
                .windows(removed.len())
                .any(|part| part == removed.as_bytes())
        }));
    }
    drop(old_pin);
    let outcome = engine.compact_history();
    assert!(
        matches!(outcome, CheckpointOutcome::Completed(_)),
        "{outcome:?}"
    );
    drop(engine);
    disk.crash();
    let deleted = if encrypted {
        marker.to_owned()
    } else {
        format!("{marker} 1")
    };
    for (name, bytes) in disk.files() {
        for sentinel in [deleted.as_str(), removed] {
            assert!(
                !bytes
                    .windows(sentinel.len())
                    .any(|part| part == sentinel.as_bytes()),
                "{name}"
            );
        }
    }
    let mut engine = EngineStore::open_with_fs(disk, options).unwrap();
    let base = engine.pin_base_rows(&table).unwrap();
    let mut rows = Vec::new();
    engine
        .visit_pinned_base(&base, |row| {
            rows.push(row.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rows,
        [vec![
            Value::Int64(Some(1)),
            Value::Text(Some(format!("{marker} 2")))
        ]]
    );
}
