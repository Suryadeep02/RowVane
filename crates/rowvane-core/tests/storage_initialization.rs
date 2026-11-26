mod storage_support;
use rowvane_core::{durable::Id, storage::OwnedDirectory};
use storage_support::ModelFs;
fn id() -> Id {
    Id::new("11111111-1111-4111-8111-111111111111").unwrap()
}

#[test]
fn every_initialization_boundary_recovers_complete_authority_or_preserved_incompleteness() {
    let baseline = ModelFs::new();
    let owner = OwnedDirectory::initialize_with(baseline.clone(), id()).unwrap();
    let metadata = owner.metadata().clone();
    drop(owner);
    let trace = baseline.trace();
    eprintln!("Initialization fault boundaries checked: {}", trace.len());
    assert!(trace.len() > 40);
    for (cut, point) in trace.iter().enumerate() {
        let disk = ModelFs::new();
        disk.fail_at(cut);
        let result = OwnedDirectory::initialize_with(disk.clone(), id());
        let acknowledged = result.is_ok();
        drop(result);
        disk.crash();
        let before = disk.files();
        match OwnedDirectory::open_with(disk.clone()) {
            Ok(mut owner) => {
                assert_eq!(owner.metadata(), &metadata, "cut {cut}: {point}");
                assert_eq!(owner.wal_size().unwrap(), owner.wal_header_bytes());
            }
            Err(error) => {
                assert!(
                    !acknowledged,
                    "acknowledged initialization lost at {cut}: {point}"
                );
                assert_eq!(
                    error.code, "INCOMPLETE_INITIALIZATION",
                    "cut {cut}: {point}"
                );
                assert_eq!(
                    disk.files(),
                    before,
                    "failed open changed evidence at {cut}: {point}"
                );
            }
        }
    }
    baseline.crash();
    assert_eq!(
        OwnedDirectory::open_with(baseline).unwrap().metadata(),
        &metadata
    );
}

#[test]
fn modeled_lock_release_and_short_writes_allow_progress_after_faults_stop() {
    let disk = ModelFs::new();
    disk.short_writes(3);
    let owner = OwnedDirectory::initialize_with(disk.clone(), id()).unwrap();
    assert_eq!(
        match OwnedDirectory::open_with(disk.clone()) {
            Err(e) => e.code,
            Ok(_) => panic!("second owner acquired model lock"),
        },
        "DATA_DIRECTORY_LOCKED"
    );
    drop(owner);
    disk.crash();
    let owner = OwnedDirectory::open_with(disk.clone()).unwrap();
    assert_eq!(owner.instance_id(), &id());
    drop(owner);
    assert!(OwnedDirectory::open_with(disk).is_ok());
}
