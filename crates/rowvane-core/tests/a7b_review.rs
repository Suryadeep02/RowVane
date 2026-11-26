mod crash_support;
#[allow(dead_code)]
mod oracle_support;
use crash_support::*;
use rowvane_core::{limits::Limits, storage::*};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};
fn image(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    fn walk(root: &Path, path: &Path, out: &mut BTreeMap<String, Option<Vec<u8>>>) {
        if !path.exists() {
            return;
        }
        for e in fs::read_dir(path).unwrap() {
            let p = e.unwrap().path();
            let name = p.strip_prefix(root).unwrap().to_str().unwrap().into();
            if p.is_dir() {
                out.insert(name, None);
                walk(root, &p, out);
            } else {
                out.insert(name, Some(fs::read(p).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}
fn package(temp: &Temp) -> (PathBuf, PathBuf) {
    let source = temp.0.join("source");
    let package = temp.0.join("package");
    drop(EngineStore::initialize(&source, id(INSTANCE), StoreOptions::default()).unwrap());
    fs::write(source.join("Evidence"), b"AAAA").unwrap();
    fs::write(source.join("LOCK"), b"LLLL").unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(source.join("Evidence"), fs::Permissions::from_mode(0o600)).unwrap();
    ColdSource::open(&source, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    (source, package)
}
#[test]
fn restored_authority_requires_matching_guard_even_when_the_guard_is_removed() {
    let temp = Temp::new();
    let (_, package) = package(&temp);
    let target = temp.0.join("restored");
    restore_backup(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    fs::remove_file(target.join("RESTORE_REQUIRED")).unwrap();
    let before = image(&target);
    let opened = EngineStore::open(&target, StoreOptions::default());
    assert!(
        opened.is_err(),
        "missing mandatory guard opened {:?}",
        opened.as_ref().map(|s| s.lifecycle())
    );
    drop(opened);
    assert_eq!(image(&target), before);
    let manifest = decode_metadata(
        &fs::read(target.join("MANIFEST")).unwrap(),
        MetadataKind::Manifest,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(manifest).unwrap()["format_version"],
        "4"
    );
}
#[test]
fn completed_payload_never_opens_as_an_ordinary_writable_engine() {
    let temp = Temp::new();
    let (source, package) = package(&temp);
    // A second protected package includes a valid incomplete EOF.
    let metadata = decode_metadata(
        &fs::read(source.join("MANIFEST")).unwrap(),
        MetadataKind::Manifest,
    )
    .unwrap();
    let metadata = serde_json::to_value(metadata).unwrap();
    let mut wal = fs::OpenOptions::new()
        .append(true)
        .open(
            source
                .join("wal")
                .join(metadata["wal"]["file"].as_str().unwrap()),
        )
        .unwrap();
    wal.write_all(&include_bytes!("fixtures/journal/frame-v1.bin")[..7])
        .unwrap();
    wal.sync_all().unwrap();
    drop(wal);
    let package2 = temp.0.join("torn-package");
    ColdSource::open(&source, Limits::default())
        .unwrap()
        .backup_to(&package2, BackupLimits::default())
        .unwrap();
    for package in [package, package2] {
        let before = image(&package);
        let opened = EngineStore::open(package.join("data"), StoreOptions::default());
        assert!(
            opened.is_err(),
            "backup opened {:?}",
            opened.as_ref().map(|s| s.lifecycle())
        );
        drop(opened);
        assert_eq!(image(&package), before);
        assert!(verify_backup(&package, Limits::default(), BackupLimits::default()).is_ok());
    }
}
#[test]
fn exact_physical_filename_spelling_is_required_even_on_aliasing_filesystems() {
    let temp = Temp::new();
    let (_, package) = package(&temp);
    fs::rename(package.join("data/Evidence"), package.join("data/evidence")).unwrap();
    let before = image(&package);
    assert!(
        verify_backup(&package, Limits::default(), BackupLimits::default()).is_err(),
        "changed physical spelling accepted"
    );
    assert!(
        restore_backup(
            &package,
            temp.0.join("restored"),
            StoreOptions::default(),
            BackupLimits::default()
        )
        .is_err()
    );
    assert_eq!(image(&package), before);
}
#[test]
fn restore_refuses_any_recognizable_engine_ancestor_before_target_mutation() {
    let temp = Temp::new();
    let (source, package) = package(&temp);
    for path in [source.join("staging"), source.join("absent")] {
        let before = image(&source);
        let result = restore_backup(
            &package,
            path,
            StoreOptions::default(),
            BackupLimits::default(),
        );
        assert!(result.is_err(), "nested restore accepted {result:?}");
        assert_eq!(image(&source), before);
    }
}
#[test]
fn post_verification_ancillary_or_lock_bytes_must_still_match_the_recorded_index() {
    for leaf in ["Evidence", "LOCK"] {
        let temp = Temp::new();
        let (_, package) = package(&temp);
        let target = temp.0.join("restored");
        let result = restore_backup_observed(
            &package,
            &target,
            StoreOptions::default(),
            BackupLimits::default(),
            |point| {
                if point == RestorePoint::PackageVerified {
                    fs::write(package.join("data").join(leaf), b"BBBB").unwrap();
                }
            },
        );
        assert!(
            result.is_err(),
            "unindexed installed {leaf} bytes accepted: {result:?}"
        );
        if let Ok(store) = EngineStore::open(&target, StoreOptions::default()) {
            assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
        }
    }
}

#[test]
#[ignore = "requires exact predecessor build; run scripts/check-backup-compat"]
fn exact_predecessor_refuses_protected_packages_and_every_usable_interrupted_restore() {
    let executable =
        std::env::var_os("ROWVANE_PREDECESSOR_PROBE").expect("owned predecessor probe");
    let temp = Temp::new();
    let (source, package) = package(&temp);
    let run = |path: &Path| {
        std::process::Command::new(&executable)
            .arg(path)
            .output()
            .unwrap()
    };
    let control = run(&source);
    assert_eq!(control.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&control.stdout).contains("READY"));
    let before = image(&package);
    let output = run(&package.join("data"));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(image(&package), before);
    for point in [
        BackupPoint::TargetPrepared,
        BackupPoint::FilesCopied,
        BackupPoint::IndexSynchronized,
        BackupPoint::HistoryVerified,
        BackupPoint::IndexVerified,
        BackupPoint::DependenciesSynchronized,
        BackupPoint::CompletionWritten,
        BackupPoint::CompletionSynchronized,
        BackupPoint::CompletionVerified,
        BackupPoint::CompletionReplaced,
        BackupPoint::RootSynchronized,
        BackupPoint::ParentSynchronized,
    ] {
        let target = temp.0.join(format!("partial-backup-{point:?}"));
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ColdSource::open(&source, Limits::default())
                .unwrap()
                .backup_to_observed(&target, BackupLimits::default(), |p| {
                    if p == point {
                        panic!("owned backup interruption {p:?}")
                    }
                })
        }));
        assert!(interrupted.is_err());
        let before = image(&target);
        let output = run(&target.join("data"));
        assert!(
            output.status.success(),
            "{point:?}:{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(image(&target), before);
    }
    for point in [
        RestorePoint::PackageVerified,
        RestorePoint::TargetPrepared,
        RestorePoint::LockSynchronized,
        RestorePoint::MarkerWritten,
        RestorePoint::MarkerSynchronized,
        RestorePoint::MarkerDurable,
        RestorePoint::FilesCopied,
        RestorePoint::Recovered,
        RestorePoint::Verified,
    ] {
        let target = temp.0.join(format!("restored-{point:?}"));
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            restore_backup_observed(
                &package,
                &target,
                StoreOptions::default(),
                BackupLimits::default(),
                |p| {
                    if p == point {
                        panic!("owned interruption {p:?}")
                    }
                },
            )
        }));
        assert!(interrupted.is_err());
        if target.exists() {
            let before = image(&target);
            let output = run(&target);
            assert!(
                output.status.success(),
                "{point:?}:{}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert_eq!(image(&target), before);
        }
    }
    let target = temp.0.join("completed");
    restore_backup(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let before = image(&target);
    let output = run(&target);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("UNSUPPORTED_STORAGE_FORMAT"));
    assert_eq!(image(&target), before);
    fs::remove_file(target.join("RESTORE_REQUIRED")).unwrap();
    let before = image(&target);
    assert!(EngineStore::open(&target, StoreOptions::default()).is_err());
    assert!(run(&target).status.success());
    assert_eq!(image(&target), before);
    eprintln!(
        "exact37fe5a4 predecessor refuses protected data, completed restore,12backup and9restore interruption phases; ordinary source control opens"
    );
}

#[test]
fn a_resealed_replacement_index_cannot_change_the_verified_install_identity() {
    use sha2::{Digest, Sha256};
    let temp = Temp::new();
    let (_, package) = package(&temp);
    let target = temp.0.join("restored");
    let result = restore_backup_observed(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
        |point| {
            if point == RestorePoint::PackageVerified {
                fs::write(package.join("data/Evidence"), b"BBBB").unwrap();
                let mut index = fs::read(package.join("INDEX")).unwrap();
                let mut offset = 64;
                loop {
                    let len =
                        u32::from_le_bytes(index[offset + 24..offset + 28].try_into().unwrap())
                            as usize;
                    let start = offset + 32;
                    let end = start + len;
                    let mut value: serde_json::Value =
                        serde_json::from_slice(&index[start..end]).unwrap();
                    if value.get("path").and_then(|p| p.as_str()) == Some("Evidence") {
                        value["sha256"] = format!("{:x}", Sha256::digest(b"BBBB")).into();
                        let bytes = rowvane_core::canonical::encode(&value).unwrap();
                        assert_eq!(bytes.len(), len);
                        index[start..end].copy_from_slice(&bytes);
                        index[end + 8..end + 12]
                            .copy_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
                        break;
                    }
                    offset = end + 16;
                }
                fs::write(package.join("INDEX"), index).unwrap();
            }
        },
    );
    assert!(
        result.is_err(),
        "new index and matching changed bytes were installed under old identity"
    );
    assert!(!target.join("MANIFEST").exists());
}
#[test]
fn replacing_a_valid_guard_with_another_valid_guard_cannot_satisfy_authority_binding() {
    let temp = Temp::new();
    let (_, package) = package(&temp);
    let target = temp.0.join("restored");
    restore_backup(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let path = target.join("RESTORE_REQUIRED");
    let mut bytes = fs::read(&path).unwrap();
    let len = u64::from_le_bytes(bytes[16..24].try_into().unwrap()) as usize;
    let mut value: serde_json::Value = serde_json::from_slice(&bytes[32..32 + len]).unwrap();
    value["backup_index_sha256"] = "0".repeat(64).into();
    let payload = rowvane_core::canonical::encode(&value).unwrap();
    assert_eq!(payload.len(), len);
    bytes[32..32 + len].copy_from_slice(&payload);
    bytes[24..28].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
    fs::write(path, bytes).unwrap();
    let before = image(&target);
    let opened = EngineStore::open(&target, StoreOptions::default());
    assert!(opened.is_err());
    drop(opened);
    assert_eq!(image(&target), before);
}
