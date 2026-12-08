use super::{
    GatewayDirectory, WorkspaceRestore,
    cold::create_child,
    ledger::Ledger,
    runtime::{open_guarded_ledger, verify_engine_position},
    workspace_decisions::{ReviewedReapplication, read_receipt},
    workspace_restore_marker,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, ProducerStatus},
    storage::{ColdSource, EngineStore, ReconciledWriteAuthority, StoreOptions},
};
use serde::Serialize;
use std::{
    io,
    path::{Path, PathBuf},
};

pub(super) const ACTIVE_GATEWAY: &str = "active";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReleasePoint {
    GatewaySynchronized,
    EnginePublished,
}

#[derive(Serialize)]
pub(crate) struct WorkspaceRelease {
    authority_epoch: Id,
    restored_commit: DecimalU64,
    receipt_sha256: String,
}

pub(crate) fn release_workspace(
    workspace: &Path,
    expected_receipt_sha256: &str,
    options: StoreOptions,
) -> Result<WorkspaceRelease> {
    release_workspace_observed(workspace, expected_receipt_sha256, options, |_| {})
}

pub(super) fn release_workspace_observed(
    workspace: &Path,
    expected_receipt_sha256: &str,
    options: StoreOptions,
    mut observe: impl FnMut(ReleasePoint),
) -> Result<WorkspaceRelease> {
    let root = GatewayDirectory::open(workspace).map_err(storage)?;
    let directory = GatewayDirectory::open(&root.path.join("gateway")).map_err(storage)?;
    let data = root.path.join("engine");
    let restored = workspace_restore_marker(&data, Some(&directory))
        .map_err(storage)?
        .ok_or_else(mismatch)?;
    let mut store = EngineStore::open(&data, options)?;
    let receipt = read_receipt(&root, &restored)?;
    if receipt.receipt_sha256 != expected_receipt_sha256
        || restored.backup.engine.instance_id != *store.instance_id()
    {
        return Err(mismatch());
    }
    let authority = receipt.authority(restored.backup.engine.commit);
    let captured = &restored.backup.gateway;
    let engine = managed_producer(&store, &captured.producer_id)?;
    if let Some(guard) = store.restore_status().cloned() {
        if !restored.backup.engine.matches_restore(&guard) {
            return Err(mismatch());
        }
        let (_archive, _) = open_guarded_ledger(
            &directory,
            store.instance_id(),
            captured,
            &engine,
            store.options().workspace_key.clone(),
        )?;
        let active = match GatewayDirectory::open(&directory.path.join(ACTIVE_GATEWAY)) {
            Ok(active) => active,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                create_child(&directory, c"active")?
            }
            Err(error) => return Err(storage(error)),
        };
        let staged = Ledger::prepare_reconciled(
            &active,
            store.instance_id(),
            &captured.producer_id,
            &engine,
            &authority,
            store.options().workspace_key.clone(),
        )?;
        let position = staged.producer_position()?;
        verify_engine_position(&staged, &position, &engine)?;
        if position.high_water != engine.high_water_sequence
            || position.registration_commit != Some(engine.registration_commit)
            || !staged.client_slots()?.is_empty()
        {
            return Err(mismatch());
        }
        active.verify().map_err(storage)?;
        directory.verify().map_err(storage)?;
        root.verify().map_err(storage)?;
        active.folder.sync_all().map_err(storage)?;
        directory.folder.sync_all().map_err(storage)?;
        root.folder.sync_all().map_err(storage)?;
        observe(ReleasePoint::GatewaySynchronized);
        store.authorize_reconciled_writes(
            &guard,
            authority.epoch.clone(),
            &authority.decision_sha256,
        )?;
        observe(ReleasePoint::EnginePublished);
    } else {
        if store.write_authority() != Some(&authority) {
            return Err(mismatch());
        }
        let _active = open_active_gateway(&directory, &store, &restored, &authority)?;
    }
    Ok(WorkspaceRelease {
        authority_epoch: authority.epoch,
        restored_commit: authority.restored_commit,
        receipt_sha256: authority.decision_sha256,
    })
}

pub(super) fn open_active_gateway(
    directory: &GatewayDirectory,
    store: &EngineStore,
    restored: &WorkspaceRestore,
    authority: &ReconciledWriteAuthority,
) -> Result<(Ledger, Vec<ReviewedReapplication>)> {
    let parent = directory.path.parent().ok_or_else(mismatch)?;
    let root = GatewayDirectory::open(parent).map_err(storage)?;
    let receipt = read_receipt(&root, restored)?;
    if &receipt.authority(restored.backup.engine.commit) != authority
        || restored.backup.engine.instance_id != *store.instance_id()
    {
        return Err(mismatch());
    }
    let producer = &restored.backup.gateway.producer_id;
    let engine = managed_producer(store, producer)?;
    let active = GatewayDirectory::open(&directory.path.join(ACTIVE_GATEWAY)).map_err(storage)?;
    let ledger = Ledger::open_reconciled(
        &active,
        store.instance_id(),
        producer,
        authority,
        None,
        store.options().workspace_key.clone(),
    )?;
    let position = ledger.producer_position()?;
    if position.registration_commit != Some(engine.registration_commit) {
        return Err(mismatch());
    }
    verify_engine_position(&ledger, &position, &engine)?;
    let choices = receipt.reapplications()?;
    ledger.verify_reviewed_reapplications(&choices)?;
    Ok((ledger, choices))
}

pub(super) fn active_backup_directory(engine: &ColdSource, gateway: &Path) -> Result<PathBuf> {
    let authority = engine.write_authority().ok_or_else(mismatch)?;
    let directory = GatewayDirectory::open(gateway).map_err(storage)?;
    let restored = workspace_restore_marker(engine.source_path(), Some(&directory))
        .map_err(storage)?
        .ok_or_else(mismatch)?;
    let root =
        GatewayDirectory::open(directory.path.parent().ok_or_else(mismatch)?).map_err(storage)?;
    let receipt = read_receipt(&root, &restored)?;
    if &receipt.authority(restored.backup.engine.commit) != authority {
        return Err(mismatch());
    }
    Ok(directory.path.join(ACTIVE_GATEWAY))
}

fn managed_producer(store: &EngineStore, producer: &Id) -> Result<ProducerStatus> {
    if !store.producer_label(producer).is_some_and(|label| {
        rowvane_core::durable::delivery_producer_label_matches(producer, label)
    }) {
        return Err(mismatch());
    }
    store.producer_status(producer)
}

fn mismatch() -> Error {
    Error::new(
        "RECONCILIATION_AUTHORITY_MISMATCH",
        "the selected decision receipt and stopped workspace do not match",
    )
}

fn storage(_error: io::Error) -> Error {
    Error::new(
        "RECONCILIATION_RELEASE_IO",
        "could not verify or synchronize the restored write authority",
    )
}
