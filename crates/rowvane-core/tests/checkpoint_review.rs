mod storage_support;
use rowvane_core::{
    DataType, Identifier, Value, database::Mutation, durable::*, limits::Limits, storage::*,
};
use std::{
    cell::Cell,
    io::{Seek, SeekFrom, Write},
    rc::Rc,
};
use storage_support::ModelFs;
const FACT: &str = "11111111-1111-4111-8111-111111111111";
const LAB: &str = "22222222-2222-4222-8222-222222222222";
const VIEW: &str = "33333333-3333-4333-8333-333333333333";
const PROD: &str = "44444444-4444-4444-8444-444444444444";
const INST: &str = "55555555-5555-4555-8555-555555555555";
fn id(value: &str) -> Id {
    Id::new(value).unwrap()
}
fn name(value: &str) -> Identifier {
    Identifier::new(value, false).unwrap()
}
fn request(operations: Vec<Mutation>) -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations,
    }
}
fn committed(outcome: CommitOutcome) -> DurableReceipt {
    match outcome {
        CommitOutcome::Committed(receipt) => receipt,
        other => panic!("{other:?}"),
    }
}
fn checkpoint(outcome: CheckpointOutcome) -> CheckpointReport {
    match outcome {
        CheckpointOutcome::Completed(report) => report,
        other => panic!("{other:?}"),
    }
}
fn definition(fact: bool) -> TableDefinition {
    let mut columns = vec![StoredColumn {
        column_id: id(FACT),
        name: name("id"),
        data_type: DataType::Int64,
        nullable: false,
    }];
    if fact {
        columns.push(StoredColumn {
            column_id: id(LAB),
            name: name("label"),
            data_type: DataType::Int64,
            nullable: false,
        });
    }
    TableDefinition {
        name: name(if fact { "facts" } else { "labels" }),
        primary_key_column_id: id(FACT),
        columns,
    }
}
fn insert_fact(table: &str, key: i64) -> Mutation {
    Mutation::Insert {
        table_id: table.into(),
        row: vec![Value::Int64(Some(key)), Value::Int64(Some(1))],
    }
}
fn producer_history(who: &str) -> (ModelFs, EngineStore<ModelFs>, usize) {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INST), StoreOptions::default()).unwrap();
    committed(store.register_producer(
        id(who),
        RegistrationDefinition {
            label: "review-proof".into(),
        },
    ));
    let start = disk.files()[&StorageFile::Wal(1).relative()].len();
    committed(store.submit(&id(who), 1, request(vec![])));
    (disk, store, start)
}
fn overwrite(disk: &ModelFs, role: StorageFile, offset: u64, bytes: &[u8]) {
    use rowvane_core::journal::JournalIo;
    let mut file = disk.clone().open_file(role).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}
#[test]
fn retired_semantically_wrong_but_canonical_frame_is_preserved_before_any_unlink() {
    let (other, _other_owner, start) = producer_history(LAB);
    let replacement = other.files()[&StorageFile::Wal(1).relative()][start..].to_vec();
    let (control, control_owner, start) = producer_history(FACT);
    drop(control_owner);
    overwrite(&control, StorageFile::Wal(1), start as u64, &replacement);
    assert!(
        matches!(EngineStore::open_with_fs(control, StoreOptions::default()), Err(error) if error.code == "REPLAY_MISMATCH")
    );
    let (disk, mut store, start) = producer_history(FACT);
    checkpoint(store.checkpoint());
    committed(store.submit(&id(FACT), 2, request(vec![])));
    overwrite(&disk, StorageFile::Wal(1), start as u64, &replacement);
    let before = disk.files();
    assert!(matches!(store.checkpoint(), CheckpointOutcome::Unknown(_)));
    for role in [StorageFile::Wal(1), StorageFile::Checkpoint(0)] {
        assert_eq!(
            disk.files().get(&role.relative()),
            before.get(&role.relative())
        );
    }
    assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
}
#[test]
fn damaged_next_retained_checkpoint_or_wal_cannot_replace_the_last_healthy_previous() {
    for damaged in [StorageFile::Checkpoint(2), StorageFile::Wal(2)] {
        let (disk, mut store, _) = producer_history(FACT);
        checkpoint(store.checkpoint());
        committed(store.submit(&id(FACT), 2, request(vec![])));
        overwrite(&disk, damaged, 0, b"X");
        let before = disk.files();
        assert!(
            matches!(store.checkpoint(), CheckpointOutcome::Unknown(_)),
            "damaged {damaged:?}"
        );
        for role in [
            damaged,
            StorageFile::Checkpoint(0),
            StorageFile::Wal(1),
            StorageFile::Manifest,
        ] {
            assert_eq!(
                disk.files().get(&role.relative()),
                before.get(&role.relative()),
                "{role:?}"
            );
        }
        assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
    }
}
#[test]
fn skewed_checkpoint_reopens_in_both_table_orders_under_original_staging_and_retracts() {
    for (facts, labels) in [(FACT, LAB), (LAB, FACT)] {
        let options = StoreOptions {
            limits: Limits {
                max_staged_bytes: 262144,
                ..Limits::default()
            },
            checkpoint_commits: 0,
            checkpoint_wal_bytes: 0,
            ..StoreOptions::default()
        };
        let disk = ModelFs::new();
        let mut store =
            EngineStore::initialize_with_fs(disk.clone(), id(INST), options.clone()).unwrap();
        committed(store.create_table(id(facts), definition(true)));
        committed(store.create_table(id(labels), definition(false)));
        committed(store.register_view(
            id(VIEW),
            name("stats"),
            "SELECT COUNT(*) AS n FROM facts JOIN labels ON facts.label=labels.id".into(),
        ));
        committed(store.register_producer(
            id(PROD),
            RegistrationDefinition {
                label: "skew".into(),
            },
        ));
        committed(store.submit(
            &id(PROD),
            1,
            request(vec![Mutation::Insert {
                table_id: labels.into(),
                row: vec![Value::Int64(Some(1))],
            }]),
        ));
        for key in 0..264 {
            committed(store.submit(
                &id(PROD),
                key as u64 + 2,
                request(vec![insert_fact(facts, key)]),
            ));
        }
        assert_eq!(store.published_commit(), 269);
        let bases = store.base_snapshot().unwrap();
        drop(store);
        let mut store = EngineStore::open_with_fs(disk.clone(), options.clone()).unwrap();
        checkpoint(store.checkpoint());
        drop(store);
        let mut store = EngineStore::open_with_fs(disk, options).unwrap();
        assert_eq!(store.base_snapshot().unwrap(), bases);
        assert_eq!(
            store.snapshot(VIEW).unwrap().result.rows(),
            &std::collections::BTreeMap::from([(vec![Value::Int128(Some(264))], 1)])
        );
        committed(store.submit(
            &id(PROD),
            266,
            request(vec![Mutation::Delete {
                table_id: facts.into(),
                key: Value::Int64(Some(0)),
            }]),
        ));
        assert_eq!(
            store.snapshot(VIEW).unwrap().result.rows(),
            &std::collections::BTreeMap::from([(vec![Value::Int128(Some(263))], 1)])
        );
    }
}
#[test]
fn sparse_producer_receipts_must_have_enough_unoccupied_historical_positions() {
    let mut state = DurableState::new(Limits::default());
    for who in [FACT, LAB] {
        let DurablePreparation::Pending(candidate) = state
            .prepare_producer(
                id(who),
                RegistrationDefinition {
                    label: "sparse".into(),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        state.publish(*candidate).unwrap();
    }
    for (who, sequence) in [(FACT, 1), (FACT, 2), (LAB, 1)] {
        let DurablePreparation::Pending(candidate) = state
            .prepare_submit(&id(who), sequence, request(vec![]))
            .unwrap()
        else {
            panic!()
        };
        state.publish(*candidate).unwrap();
    }
    let mut snapshot = state.snapshot_state().unwrap();
    snapshot.producers[0]
        .latest_receipt
        .as_mut()
        .unwrap()
        .commit = DecimalU64::new(3);
    assert_eq!(
        DurableState::from_snapshot(snapshot, Limits::default())
            .unwrap_err()
            .code,
        "CORRUPT_CHECKPOINT"
    );
}
#[test]
fn owned_snapshot_charges_both_registration_version_string_capacities() {
    let mut state = DurableState::new(Limits::default());
    let DurablePreparation::Pending(candidate) = state
        .prepare_producer(
            id(FACT),
            RegistrationDefinition {
                label: "capacity".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    state.publish(*candidate).unwrap();
    for semantic in [false, true] {
        let mut snapshot = state.snapshot_state().unwrap();
        let registration = &mut snapshot.producers[0].registration;
        let version = if semantic {
            &mut registration.semantic_version
        } else {
            &mut registration.payload_version
        };
        version.reserve_exact(8 * 1_048_576);
        assert_eq!(
            DurableState::from_snapshot(
                snapshot,
                Limits {
                    max_staged_bytes: 65536,
                    ..Limits::default()
                }
            )
            .unwrap_err()
            .code,
            "RECOVERY_RESOURCE_INCOMPATIBLE"
        );
    }
}
#[derive(Clone)]
struct CountingSpace {
    disk: ModelFs,
    starting_bytes: Rc<Cell<u64>>,
    room: Rc<Cell<u64>>,
}
impl CountingSpace {
    fn used(&self) -> u64 {
        self.disk
            .files()
            .values()
            .map(|bytes| bytes.len() as u64)
            .sum()
    }
    fn set_free(&self, bytes: u64) {
        self.starting_bytes.set(self.used());
        self.room.set(bytes);
    }
}
impl StorageFs for CountingSpace {
    type File = <ModelFs as StorageFs>::File;
    type ReadFile = <ModelFs as StorageFs>::ReadFile;
    type Lock = <ModelFs as StorageFs>::Lock;
    fn available_space(&self) -> rowvane_core::Result<u64> {
        self.disk.available_space()?;
        let now = self.used();
        let start = self.starting_bytes.get();
        Ok(if now >= start {
            self.room.get().saturating_sub(now - start)
        } else {
            self.room.get().saturating_add(start - now)
        })
    }
    fn root_empty(&self) -> rowvane_core::Result<bool> {
        self.disk.root_empty()
    }
    fn prepare_root(&mut self) -> rowvane_core::Result<()> {
        self.disk.prepare_root()
    }
    fn sync_parent(&mut self) -> rowvane_core::Result<()> {
        self.disk.sync_parent()
    }
    fn create_dir(&mut self, d: StorageDir) -> rowvane_core::Result<()> {
        self.disk.create_dir(d)
    }
    fn sync_dir(&mut self, d: StorageDir) -> rowvane_core::Result<()> {
        self.disk.sync_dir(d)
    }
    fn directory_exists(&self, d: StorageDir) -> rowvane_core::Result<bool> {
        self.disk.directory_exists(d)
    }
    fn file_exists(&self, p: StorageFile) -> rowvane_core::Result<bool> {
        self.disk.file_exists(p)
    }
    fn create_lock(&mut self) -> rowvane_core::Result<Self::Lock> {
        self.disk.create_lock()
    }
    fn lock_existing(&mut self) -> rowvane_core::Result<Self::Lock> {
        self.disk.lock_existing()
    }
    fn create_file(&mut self, p: StorageFile) -> rowvane_core::Result<Self::File> {
        self.disk.create_file(p)
    }
    fn open_file(&mut self, p: StorageFile) -> rowvane_core::Result<Self::File> {
        self.disk.open_file(p)
    }
    fn open_readonly(&mut self, p: StorageFile) -> rowvane_core::Result<Self::ReadFile> {
        self.disk.open_readonly(p)
    }
    fn sync_existing(&mut self, p: StorageFile) -> rowvane_core::Result<()> {
        self.disk.sync_existing(p)
    }
    fn inventory(&mut self, d: StorageDir, n: usize) -> rowvane_core::Result<Vec<StorageEntry>> {
        self.disk.inventory(d, n)
    }
    fn remove_file(&mut self, p: StorageFile) -> rowvane_core::Result<()> {
        self.disk.remove_file(p)
    }
    fn rename(&mut self, a: StorageFile, b: StorageFile) -> rowvane_core::Result<()> {
        self.disk.rename(a, b)
    }
}
#[test]
fn shrinking_space_after_rotation_rejects_the_new_request_before_append() {
    fn fixture() -> (ModelFs, EngineStore<ModelFs>) {
        let disk = ModelFs::new();
        let mut store =
            EngineStore::initialize_with_fs(disk.clone(), id(INST), StoreOptions::default())
                .unwrap();
        committed(store.create_table(id(FACT), definition(true)));
        committed(store.register_producer(
            id(PROD),
            RegistrationDefinition {
                label: "space".into(),
            },
        ));
        for batch in 0..5 {
            committed(
                store.submit(
                    &id(PROD),
                    batch + 1,
                    request(
                        (0..20)
                            .map(|key| insert_fact(FACT, (batch * 20 + key) as i64))
                            .collect(),
                    ),
                ),
            );
        }
        committed(store.submit(&id(PROD), 6, request(vec![])));
        (disk, store)
    }
    let (_control, mut control) = fixture();
    let current = checkpoint(control.checkpoint());
    committed(control.submit(&id(PROD), 7, request(vec![])));
    let future = checkpoint(control.checkpoint());
    let (disk, store) = fixture();
    drop(store);
    let counted = CountingSpace {
        disk: disk.clone(),
        starting_bytes: Rc::new(Cell::new(0)),
        room: Rc::new(Cell::new(u64::MAX)),
    };
    counted.set_free(current.bytes.max(future.bytes) + 2048 + 96);
    let mut store = EngineStore::open_with_fs(
        counted.clone(),
        StoreOptions {
            minimum_free_bytes: 0,
            checkpoint_commits: 1,
            max_payload_bytes: 2048,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    assert!(
        matches!(store.submit(&id(PROD),7,request(vec![])),CommitOutcome::Rejected(error) if error.code=="DISK_BUDGET_EXCEEDED")
    );
    assert_eq!(store.published_commit(), 8);
    let profile = store.last_checkpoint_profile().unwrap();
    assert_eq!(profile.trigger, CheckpointTrigger::Automatic);
    assert_eq!(profile.cut, current.cut);
    assert_eq!(profile.generation, current.generation);
    assert_eq!(
        store
            .producer_status(&id(PROD))
            .unwrap()
            .high_water_sequence,
        6
    );
    counted.set_free(u64::MAX);
    assert_eq!(
        committed(store.submit(&id(PROD), 7, request(vec![]))).commit(),
        9
    );
}
fn replace_file(disk: &ModelFs, role: StorageFile, bytes: &[u8]) {
    use rowvane_core::journal::JournalIo;
    let mut file = disk.clone().open_file(role).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(bytes).unwrap();
    file.set_len(bytes.len() as u64).unwrap();
    file.sync_all().unwrap();
}
#[test]
fn legacy_unsealed_previous_is_preserved_while_new_sealed_generations_retire_normally() {
    let (disk, mut store, _) = producer_history(FACT);
    checkpoint(store.checkpoint());
    drop(store);
    let MetadataRecord::ManifestV3(m) =
        decode_metadata(&disk.files()["MANIFEST"], MetadataKind::Manifest).unwrap()
    else {
        panic!()
    };
    let legacy = MetadataRecord::ManifestV2(CheckpointManifest {
        format_version: DecimalU64::new(2),
        semantic_version: m.semantic_version,
        instance_id: m.instance_id,
        checkpoint: m.checkpoint,
        wal: m.wal,
        previous: m.previous.map(|p| p.generation),
        exhausted: m.exhausted,
    });
    replace_file(
        &disk,
        StorageFile::Manifest,
        &encode_metadata(&legacy).unwrap(),
    );
    let before = disk.files();
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    committed(store.submit(&id(FACT), 2, request(vec![])));
    assert_eq!(checkpoint(store.checkpoint()).retired_files, 0);
    committed(store.submit(&id(FACT), 3, request(vec![])));
    assert_eq!(checkpoint(store.checkpoint()).retired_files, 2);
    for role in [StorageFile::Checkpoint(0), StorageFile::Wal(1)] {
        assert_eq!(
            disk.files().get(&role.relative()),
            before.get(&role.relative())
        );
    }
    assert!(
        !disk
            .files()
            .contains_key(&StorageFile::Checkpoint(2).relative())
    );
    assert!(!disk.files().contains_key(&StorageFile::Wal(2).relative()));
}
#[test]
fn recovered_verified_seal_excludes_quarantined_torn_bytes_then_extends_successful_appends() {
    let (disk, mut store, _) = producer_history(FACT);
    committed(store.submit(&id(FACT), 2, request(vec![])));
    drop(store);
    let mut bytes = disk.files()[&StorageFile::Wal(1).relative()].clone();
    bytes.truncate(bytes.len() - 8); // Complete typed body, incomplete footer.
    replace_file(&disk, StorageFile::Wal(1), &bytes);
    let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 2);
    let quarantine = store.recovery_report().quarantine_file.unwrap();
    let quarantined = disk.files()[&quarantine.relative()].clone();
    committed(store.submit(&id(FACT), 2, request(vec![])));
    checkpoint(store.checkpoint());
    let MetadataRecord::ManifestV3(m) =
        decode_metadata(&disk.files()["MANIFEST"], MetadataKind::Manifest).unwrap()
    else {
        panic!()
    };
    use sha2::{Digest, Sha256};
    let complete = &disk.files()[&StorageFile::Wal(1).relative()];
    assert_eq!(
        m.previous.as_ref().unwrap().wal_seal.bytes.get(),
        complete.len() as u64
    );
    assert_eq!(
        m.previous.unwrap().wal_seal.sha256,
        format!("{:x}", Sha256::digest(complete))
    );
    committed(store.submit(&id(FACT), 3, request(vec![])));
    assert_eq!(checkpoint(store.checkpoint()).retired_files, 2);
    assert_eq!(disk.files()[&quarantine.relative()], quarantined);
}
