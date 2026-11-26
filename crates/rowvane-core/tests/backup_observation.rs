use rowvane_core::{durable::Id, limits::Limits, storage::*};
mod crash_support;
#[allow(dead_code)]
mod oracle_support;
#[test]
fn backup_observation_reports_durability_dependencies_and_completion_order() {
    let temp = crash_support::Temp::new();
    let root = temp.0.join("source");
    drop(
        EngineStore::initialize(
            &root,
            Id::new(crash_support::INSTANCE).unwrap(),
            StoreOptions::default(),
        )
        .unwrap(),
    );
    let mut points = Vec::new();
    let report = ColdSource::open(&root, Limits::default())
        .unwrap()
        .backup_to_observed(temp.0.join("package"), BackupLimits::default(), |p| {
            points.push(p)
        })
        .unwrap();
    assert_eq!(report.commit, 0);
    assert_eq!(
        points,
        vec![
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
            BackupPoint::ParentSynchronized
        ]
    );
}
