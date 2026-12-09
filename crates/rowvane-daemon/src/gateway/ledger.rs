use super::{
    GatewayDirectory, GatewayLock,
    cold::{GatewayFile, RESTORED_DATABASE, existing_file, verify_guarded_files},
    workspace_decisions::ReviewedReapplication,
    workspace_restore::GATEWAY_GUARD,
};
use crate::session;
use rowvane_core::{
    Error, Result,
    durable::{Id, ProducerStatus, Request, StableReceipt, request_bytes},
    privacy::WorkspaceKey,
    storage::ReconciledWriteAuthority,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

mod client_slots;
use client_slots::{client_for, legacy_retry, slot_record};

const LEDGER_FILE: &str = "delivery.sqlite3";
const LOCK_FILE: &str = "gateway.lock";
const APPLICATION_ID: u32 = u32::from_be_bytes(*b"RWVG");
const FORMAT: u32 = 2;
const RECONCILED_FORMAT: u32 = 3;
const ENCRYPTED_FORMAT: u32 = 4;
const ENCRYPTED_RECONCILED_FORMAT: u32 = 5;
pub(crate) const MIN_SQLITE_VERSION: i32 = 3_051_003;
const MAX_CLIENTS: u32 = 16;
const MAX_SUBMISSION_BYTES: usize = 1024 * 1024;
const MAX_PENDING_BYTES: i64 = 8 * 1024 * 1024;
const MAX_RECEIPT_BYTES: i64 = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ClientKey {
    pub(super) slot: u32,
    pub(super) generation: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Client {
    pub(super) key: ClientKey,
    pub(super) label: String,
    pub(super) high_water: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Submission {
    pub(super) client: ClientKey,
    pub(super) sequence: u64,
    pub(super) id: Id,
    pub(super) sha256: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DeliveryState {
    Accepted,
    Assigned,
    Terminal,
    Acknowledged,
    Fenced,
}

impl DeliveryState {
    fn from_storage(state: &str) -> Result<Self> {
        match state {
            "accepted" => Ok(Self::Accepted),
            "assigned" => Ok(Self::Assigned),
            "terminal" => Ok(Self::Terminal),
            "acknowledged" => Ok(Self::Acknowledged),
            "fenced" => Ok(Self::Fenced),
            _ => Err(format_error()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Delivery {
    pub(super) submission: Submission,
    pub(super) state: DeliveryState,
    pub(super) engine_sequence: Option<u64>,
    pub(super) receipt: Option<Receipt>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Assignment {
    pub(super) submission: Submission,
    pub(super) producer: Id,
    pub(super) sequence: u64,
    pub(super) request: Request,
}

pub(super) struct EnginePosition {
    pub(super) producer: Id,
    pub(super) registration_commit: Option<u64>,
    pub(super) high_water: u64,
    pub(super) last_sha256: Option<String>,
    pub(super) last_receipt: Option<StableReceipt>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Receipt {
    Committed(StableReceipt),
    Rejected { code: String },
}

pub(super) enum ReapplicationDelivery {
    NotSubmitted,
    Retained(Delivery),
    Superseded(Submission),
}

pub(super) struct Ledger {
    connection: Connection,
    _lock: GatewayLock,
    format: u32,
    authority_epoch: Option<Id>,
    encryption: Option<LedgerCipher>,
}

struct LedgerCipher {
    key: Arc<WorkspaceKey>,
    instance: [u8; 16],
}

impl LedgerCipher {
    const PROOF: &'static [u8] = b"rowvane delivery ledger v1";

    fn new(key: Arc<WorkspaceKey>, instance: &Id) -> Self {
        let bytes = u128::from_str_radix(&instance.as_str().replace('-', ""), 16)
            .expect("validated instance UUID")
            .to_be_bytes();
        Self {
            key,
            instance: bytes,
        }
    }

    fn proof(&self) -> Result<Vec<u8>> {
        self.key
            .seal_gateway_field(self.instance, [0; 32], Self::PROOF, Self::PROOF.len())
    }

    fn authenticate(&self, proof: &[u8]) -> Result<()> {
        let clear =
            self.key
                .open_gateway_field(self.instance, [0; 32], proof, Self::PROOF.len())?;
        if clear.as_slice() != Self::PROOF {
            return Err(format_error());
        }
        Ok(())
    }

    fn bind_body(submission: &Submission) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rowvane delivery body v1");
        digest.update(submission.id.as_str().as_bytes());
        digest.update(submission.client.slot.to_le_bytes());
        digest.update(submission.client.generation.to_le_bytes());
        digest.update(submission.sequence.to_le_bytes());
        digest.update(submission.sha256.as_bytes());
        digest.finalize().into()
    }

    fn seal_body(&self, submission: &Submission, clear: Vec<u8>) -> Result<Vec<u8>> {
        let clear = zeroize::Zeroizing::new(clear);
        self.key.seal_gateway_field(
            self.instance,
            Self::bind_body(submission),
            &clear,
            MAX_SUBMISSION_BYTES,
        )
    }

    fn open_body(
        &self,
        submission: &Submission,
        sealed: &[u8],
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        self.key.open_gateway_field(
            self.instance,
            Self::bind_body(submission),
            sealed,
            MAX_SUBMISSION_BYTES,
        )
    }

    fn bind_label(key: ClientKey) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rowvane delivery label v1");
        digest.update(key.slot.to_le_bytes());
        digest.update(key.generation.to_le_bytes());
        digest.finalize().into()
    }

    fn label_for_storage(&self, key: ClientKey, label: &str) -> Result<Vec<u8>> {
        self.key
            .seal_gateway_field(self.instance, Self::bind_label(key), label.as_bytes(), 128)
    }

    fn label_from_storage(&self, key: ClientKey, sealed: &[u8]) -> Result<String> {
        let mut clear =
            self.key
                .open_gateway_field(self.instance, Self::bind_label(key), sealed, 128)?;
        String::from_utf8(std::mem::take(&mut *clear)).map_err(|_| format_error())
    }
}

fn stored_label(
    encryption: Option<&LedgerCipher>,
    key: ClientKey,
    label: &str,
) -> Result<rusqlite::types::Value> {
    match encryption {
        Some(mode) => mode
            .label_for_storage(key, label)
            .map(rusqlite::types::Value::Blob),
        None => Ok(rusqlite::types::Value::Text(label.to_owned())),
    }
}

impl Ledger {
    pub(super) fn retention_usage(&self) -> Result<(i64, i64)> {
        self.connection
            .query_row(
                "SELECT count(body), coalesce(sum(length(body)), 0) FROM submissions",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sql)
    }

    #[cfg(test)]
    pub(super) fn open(directory: &Path, instance: &Id) -> Result<Self> {
        let directory = GatewayDirectory::open(directory).map_err(storage)?;
        let mut ledger = Self::open_for(&directory, instance, None, None)?;
        ledger.migrate_after_binding(&directory)?;
        Ok(ledger)
    }

    pub(super) fn open_for(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: Option<&Id>,
        inspection_budget: Option<u64>,
    ) -> Result<Self> {
        Self::open_mode(
            directory,
            instance,
            producer,
            inspection_budget,
            None,
            None,
            None,
        )
    }

    pub(super) fn open_for_key(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: Option<&Id>,
        inspection_budget: Option<u64>,
        key: Option<Arc<WorkspaceKey>>,
    ) -> Result<Self> {
        if let Some(key) = key {
            Self::open_encrypted(directory, instance, producer, inspection_budget, key)
        } else {
            Self::open_for(directory, instance, producer, inspection_budget)
        }
    }

    pub(super) fn open_encrypted(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: Option<&Id>,
        inspection_budget: Option<u64>,
        key: Arc<WorkspaceKey>,
    ) -> Result<Self> {
        Self::open_mode(
            directory,
            instance,
            producer,
            inspection_budget,
            None,
            None,
            Some(LedgerCipher::new(key, instance)),
        )
    }

    pub(super) fn open_guarded(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: &Id,
        files: &[GatewayFile],
        key: Option<Arc<WorkspaceKey>>,
    ) -> Result<Self> {
        Self::open_mode(
            directory,
            instance,
            Some(producer),
            Some(rowvane_core::storage::BackupLimits::default().max_staged_bytes),
            Some(files),
            None,
            key.map(|key| LedgerCipher::new(key, instance)),
        )
    }

    pub(super) fn open_reconciled(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: &Id,
        authority: &ReconciledWriteAuthority,
        inspection_budget: Option<u64>,
        key: Option<Arc<WorkspaceKey>>,
    ) -> Result<Self> {
        Self::open_mode(
            directory,
            instance,
            Some(producer),
            inspection_budget,
            None,
            Some(authority),
            key.map(|key| LedgerCipher::new(key, instance)),
        )
    }

    pub(super) fn prepare_reconciled(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: &Id,
        engine: &ProducerStatus,
        authority: &ReconciledWriteAuthority,
        key: Option<Arc<WorkspaceKey>>,
    ) -> Result<Self> {
        match Self::open_reconciled(directory, instance, producer, authority, None, key.clone()) {
            Ok(existing) => return Ok(existing),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "GATEWAY_LEDGER_MISSING" | "GATEWAY_FORMAT"
                ) => {}
            Err(error) => return Err(error),
        }
        let mut staged = Self::open_for_key(directory, instance, None, None, key)?;
        let before = staged.producer_position()?;
        if before.registration_commit.is_some()
            || before.high_water != 0
            || !staged.client_slots()?.is_empty()
        {
            return Err(format_error());
        }
        let receipt = engine
            .latest_receipt
            .clone()
            .map(|receipt| serde_json::to_string(&Receipt::Committed(receipt)))
            .transpose()
            .map_err(|_| format_error())?;
        let tx = staged
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        tx.execute_batch(
            "CREATE TABLE write_authority (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                epoch TEXT NOT NULL CHECK (length(epoch) = 36),
                decision_sha256 TEXT NOT NULL CHECK (length(decision_sha256) = 64)
            ) STRICT;
            CREATE TABLE workspace_reapplications (
                review INTEGER PRIMARY KEY CHECK (review BETWEEN 1 AND 32),
                slot INTEGER NOT NULL CHECK (slot BETWEEN 1 AND 16),
                generation BLOB NOT NULL CHECK (length(generation) = 8),
                sequence BLOB NOT NULL CHECK (length(sequence) = 8),
                submission_id TEXT NOT NULL CHECK (length(submission_id) = 36),
                sha256 TEXT NOT NULL CHECK (length(sha256) = 64),
                review_sha256 TEXT NOT NULL CHECK (length(review_sha256) = 64),
                UNIQUE (slot, generation, sequence)
            ) STRICT",
        )
        .map_err(sql)?;
        tx.execute(
            "INSERT INTO write_authority VALUES (1, ?1, ?2)",
            params![authority.epoch.as_str(), authority.decision_sha256],
        )
        .map_err(sql)?;
        tx.execute(
            "UPDATE ledger SET engine_producer = ?1, producer_registration_commit = ?2,
                 producer_high_water = ?3, producer_sha256 = ?4, producer_receipt = ?5 WHERE id = 1",
            params![
                producer.as_str(), engine.registration_commit.to_be_bytes(),
                engine.high_water_sequence.to_be_bytes(), engine.latest_request_sha256, receipt,
            ],
        ).map_err(sql)?;
        tx.pragma_update(
            None,
            "user_version",
            if staged.encryption.is_some() {
                ENCRYPTED_RECONCILED_FORMAT
            } else {
                RECONCILED_FORMAT
            },
        )
        .map_err(sql)?;
        verify_contents(&tx, FORMAT, staged.encryption.as_ref())?;
        directory.verify().map_err(storage)?;
        tx.commit().map_err(sql)?;
        directory.folder.sync_all().map_err(storage)?;
        staged.authority_epoch = Some(authority.epoch.clone());
        Ok(staged)
    }

    fn open_mode(
        directory: &GatewayDirectory,
        instance: &Id,
        producer: Option<&Id>,
        inspection_budget: Option<u64>,
        protected: Option<&[GatewayFile]>,
        authority: Option<&ReconciledWriteAuthority>,
        encryption: Option<LedgerCipher>,
    ) -> Result<Self> {
        if rusqlite::version_number() < MIN_SQLITE_VERSION {
            return Err(Error::new(
                "GATEWAY_FORMAT",
                "SQLite version is too old for the delivery ledger",
            ));
        }
        directory.verify().map_err(storage)?;
        let folder = &directory.folder;
        if !session::private(&folder.metadata().map_err(storage)?, 0o700) {
            return Err(Error::new(
                "GATEWAY_STORAGE",
                "gateway directory must be owner-only (0700)",
            ));
        }
        session::require_no_extended_acl(folder).map_err(storage)?;
        let (path, sidecars) = ledger_paths(directory, protected.is_some());
        check_ledger_presence(&path, &sidecars, producer.is_some())?;
        let lock_file = private_file(&directory.path.join(LOCK_FILE), true).map_err(storage)?;
        let lock = GatewayLock::acquire(lock_file).map_err(|error| match error {
            fs::TryLockError::WouldBlock => {
                Error::new("GATEWAY_IN_USE", "gateway ledger is already open")
            }
            fs::TryLockError::Error(error) => storage(error),
        })?;
        directory.verify().map_err(storage)?;
        check_restore_guard(directory, protected.is_some())?;
        private_file(&path, producer.is_none()).map_err(storage)?;
        for sidecar in sidecars {
            match private_file(&sidecar, false) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(storage(error)),
            }
        }

        directory.verify().map_err(storage)?;
        if let Some(files) = protected {
            verify_guarded_files(directory, files)?;
        }
        let mut connection = Connection::open_with_flags(
            path,
            if protected.is_some() {
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW
            } else {
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW
            },
        )
        .map_err(sql)?;
        if let Some(bytes) = inspection_budget {
            let row_limit = (bytes / 8).min((MAX_SUBMISSION_BYTES + 4096) as u64) as i32;
            connection
                .set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, row_limit)
                .map_err(sql)?;
            let cache_kib = (bytes / 4096).min(2048) as i32;
            connection
                .pragma_update(None, "cache_size", -cache_kib)
                .map_err(sql)?;
            connection
                .pragma_update(None, "mmap_size", 0)
                .map_err(sql)?;
            connection
                .pragma_update(None, "temp_store", "MEMORY")
                .map_err(sql)?;
        }
        directory.verify().map_err(storage)?;
        connection
            .busy_timeout(Duration::from_millis(500))
            .map_err(sql)?;
        connection
            .pragma_update(None, "trusted_schema", "OFF")
            .map_err(sql)?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(sql)?;
        let app = connection
            .pragma_query_value(None, "application_id", |row| row.get::<_, u32>(0))
            .map_err(sql)?;
        let format = connection
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .map_err(sql)?;
        if matches!(format, ENCRYPTED_FORMAT | ENCRYPTED_RECONCILED_FORMAT) && encryption.is_none()
        {
            return Err(Error::new(
                "KEY_REQUIRED",
                "encrypted delivery ledger requires its key",
            ));
        }
        let mut authority_epoch = None;
        let fresh = if app == 0 && format == 0 {
            if producer.is_some() {
                return Err(missing_ledger());
            }
            let objects = connection
                .query_row("SELECT count(*) FROM sqlite_schema", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(sql)?;
            if objects != 0 {
                return Err(format_error());
            }
            true
        } else if app == APPLICATION_ID
            && match format {
                1 | FORMAT => authority.is_none() && encryption.is_none(),
                RECONCILED_FORMAT => {
                    encryption.is_none() && (authority.is_some() || protected.is_some())
                }
                ENCRYPTED_FORMAT => authority.is_none() && encryption.is_some(),
                ENCRYPTED_RECONCILED_FORMAT => {
                    encryption.is_some() && (authority.is_some() || protected.is_some())
                }
                _ => false,
            }
        {
            if let Some(encryption) = &encryption {
                let proof = connection
                    .query_row(
                        "SELECT proof FROM encryption WHERE id = 1 AND length(proof) <= 256",
                        [],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .map_err(sql)?;
                encryption.authenticate(&proof)?;
            }
            let stored = connection
                .query_row(
                    "SELECT engine_instance FROM ledger WHERE id = 1 AND length(CAST(engine_instance AS BLOB)) = 36",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .optional().map_err(sql)?.ok_or_else(format_error)?;
            if stored != instance.as_str() {
                return Err(Error::new(
                    "GATEWAY_INSTANCE_MISMATCH",
                    "delivery ledger belongs to a different engine",
                ));
            }
            if let Some(expected) = producer
                && &engine_position(&connection)?.producer != expected
            {
                return Err(Error::new(
                    "GATEWAY_ENGINE_MISMATCH",
                    "delivery ledger belongs to a different engine producer",
                ));
            }
            if matches!(format, RECONCILED_FORMAT | ENCRYPTED_RECONCILED_FORMAT) {
                let (epoch, digest) = connection
                    .query_row(
                        "SELECT epoch, decision_sha256 FROM write_authority WHERE id = 1
                         AND length(CAST(epoch AS BLOB)) = 36
                         AND length(CAST(decision_sha256 AS BLOB)) = 64",
                        [],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                    )
                    .optional()
                    .map_err(sql)?
                    .ok_or_else(format_error)?;
                let epoch = Id::new(&epoch)?;
                if !valid_digest(&digest)
                    || authority.is_some_and(|authority| {
                        authority.epoch != epoch || authority.decision_sha256 != digest
                    })
                {
                    return Err(format_error());
                }
                authority_epoch = Some(epoch);
                verify_reapplications(&connection, encryption.as_ref())?;
            }
            verify_contents(&connection, format.min(FORMAT), encryption.as_ref())?;
            false
        } else {
            return Err(format_error());
        };

        let mode = if protected.is_some() {
            connection.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))
        } else {
            connection
                .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get::<_, String>(0))
        }
        .map_err(sql)?;
        if mode != "wal" {
            return Err(Error::new(
                "GATEWAY_STORAGE",
                "delivery ledger requires SQLite WAL mode",
            ));
        }
        if protected.is_none() {
            connection
                .pragma_update(None, "synchronous", "FULL")
                .map_err(sql)?;
            #[cfg(target_os = "macos")]
            {
                connection
                    .pragma_update(None, "fullfsync", "ON")
                    .map_err(sql)?;
                connection
                    .pragma_update(None, "checkpoint_fullfsync", "ON")
                    .map_err(sql)?;
            }
        }
        if fresh {
            let producer = Id::new(&session::random_id().map_err(storage)?)?;
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            let label_type = if encryption.is_some() { "BLOB" } else { "TEXT" };
            transaction
                .execute_batch(
                    &format!("CREATE TABLE ledger (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                engine_instance TEXT NOT NULL,
                engine_producer TEXT NOT NULL,
                producer_registration_commit BLOB CHECK (length(producer_registration_commit) = 8),
                producer_high_water BLOB NOT NULL CHECK (length(producer_high_water) = 8),
                producer_sha256 TEXT CHECK (length(producer_sha256) = 64),
                producer_receipt TEXT,
                CHECK ((producer_high_water = zeroblob(8)) = (producer_sha256 IS NULL)),
                CHECK ((producer_sha256 IS NULL) = (producer_receipt IS NULL))
            ) STRICT;
            CREATE TABLE clients (
                slot INTEGER PRIMARY KEY CHECK (slot > 0),
                generation BLOB NOT NULL CHECK (length(generation) = 8),
                registration_id TEXT NOT NULL UNIQUE,
                label {label_type} NOT NULL,
                high_water BLOB NOT NULL CHECK (length(high_water) = 8),
                legacy_registration_id TEXT,
                retirement_id TEXT
            ) STRICT;
            CREATE TABLE submissions (
                slot INTEGER PRIMARY KEY REFERENCES clients(slot),
                sequence BLOB NOT NULL CHECK (length(sequence) = 8),
                submission_id TEXT NOT NULL,
                sha256 TEXT NOT NULL CHECK (length(sha256) = 64),
                state TEXT NOT NULL CHECK (state IN ('accepted','assigned','terminal','acknowledged','fenced')),
                body BLOB,
                engine_sequence BLOB CHECK (length(engine_sequence) = 8),
                receipt TEXT,
                CHECK ((state IN ('accepted','assigned','terminal')) = (body IS NOT NULL)),
                CHECK ((state IN ('assigned','terminal','acknowledged')) = (engine_sequence IS NOT NULL)),
                CHECK ((state IN ('terminal','acknowledged')) = (receipt IS NOT NULL))
            ) STRICT;
            CREATE UNIQUE INDEX one_engine_assignment ON submissions((1)) WHERE state = 'assigned'"),
                )
                .map_err(sql)?;
            transaction
                .execute(
                    "INSERT INTO ledger VALUES (1, ?1, ?2, NULL, ?3, NULL, NULL)",
                    params![instance.as_str(), producer.as_str(), &0_u64.to_be_bytes()],
                )
                .map_err(sql)?;
            transaction
                .pragma_update(None, "application_id", APPLICATION_ID)
                .map_err(sql)?;
            transaction
                .pragma_update(
                    None,
                    "user_version",
                    if encryption.is_some() {
                        ENCRYPTED_FORMAT
                    } else {
                        FORMAT
                    },
                )
                .map_err(sql)?;
            if let Some(encryption) = &encryption {
                transaction.execute_batch(
                    "CREATE TABLE encryption (id INTEGER PRIMARY KEY CHECK (id = 1), proof BLOB NOT NULL) STRICT",
                ).map_err(sql)?;
                transaction
                    .execute(
                        "INSERT INTO encryption VALUES (1, ?1)",
                        [encryption.proof()?],
                    )
                    .map_err(sql)?;
            }
            client_slots::create_index(&transaction)?;
            transaction.commit().map_err(sql)?;
        }
        directory.verify().map_err(storage)?;
        folder.sync_all().map_err(storage)?;
        Ok(Self {
            connection,
            _lock: lock,
            format: if fresh { FORMAT } else { format.min(FORMAT) },
            authority_epoch,
            encryption,
        })
    }

    pub(super) fn migrate_after_binding(&mut self, directory: &GatewayDirectory) -> Result<()> {
        if self.format == FORMAT {
            return Ok(());
        }
        directory.verify().map_err(storage)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        transaction
            .execute_batch(
                "ALTER TABLE clients ADD COLUMN legacy_registration_id TEXT;
             ALTER TABLE clients ADD COLUMN retirement_id TEXT;
             UPDATE clients SET legacy_registration_id = registration_id;",
            )
            .map_err(sql)?;
        client_slots::create_index(&transaction)?;
        transaction
            .pragma_update(None, "user_version", FORMAT)
            .map_err(sql)?;
        verify_contents(&transaction, FORMAT, self.encryption.as_ref())?;
        directory.verify().map_err(storage)?;
        transaction.commit().map_err(sql)?;
        directory.folder.sync_all().map_err(storage)?;
        self.format = FORMAT;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn producer(&self) -> Result<Id> {
        engine_position(&self.connection).map(|position| position.producer)
    }

    pub(super) fn producer_position(&self) -> Result<EnginePosition> {
        engine_position(&self.connection)
    }

    pub(super) fn authority_epoch(&self) -> Option<&Id> {
        self.authority_epoch.as_ref()
    }

    pub(super) fn record_registration(&mut self, commit: u64) -> Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let current = engine_position(&tx)?.registration_commit;
        if let Some(current) = current {
            return if current == commit {
                Ok(())
            } else {
                Err(conflict())
            };
        }
        tx.execute(
            "UPDATE ledger SET producer_registration_commit = ?1 WHERE id = 1",
            [commit.to_be_bytes()],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)
    }

    pub(super) fn register(&mut self, operation: &Id, label: &str) -> Result<Client> {
        client_slots::validate_label(label)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        if let Some(existing) = legacy_retry(&tx, operation, label, self.encryption.as_ref())? {
            return Ok(existing);
        }
        let previous = tx
            .query_row("SELECT COALESCE(max(slot), 0) FROM clients", [], |row| {
                row.get::<_, u32>(0)
            })
            .map_err(sql)?;
        let slot = previous
            .checked_add(1)
            .filter(|slot| *slot <= MAX_CLIENTS)
            .ok_or_else(|| Error::new("CLIENT_LIMIT", "all gateway client slots are occupied"))?;
        let client = Client {
            key: ClientKey {
                slot,
                generation: 1,
            },
            label: label.to_owned(),
            high_water: 0,
        };
        tx.execute(
            "INSERT INTO clients (slot,generation,registration_id,label,high_water,legacy_registration_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?3)",
            params![
                slot,
                client.key.generation.to_be_bytes(),
                operation.as_str(),
                stored_label(self.encryption.as_ref(), client.key, label)?,
                0_u64.to_be_bytes()
            ],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)?;
        Ok(client)
    }

    pub(super) fn lookup(&self, submission: &Submission) -> Result<Option<Delivery>> {
        let client = client_for(
            &self.connection,
            submission.client,
            self.format,
            self.encryption.as_ref(),
        )?;
        let found = observe(&self.connection, &client, submission)?;
        Ok(found.filter(|delivery| delivery.submission.sequence == submission.sequence))
    }

    pub(super) fn inventory(&self) -> Result<Vec<(Client, Option<Delivery>)>> {
        Ok(self
            .client_slots()?
            .into_iter()
            .filter(|(record, _)| record.retirement_id.is_none())
            .map(|(record, latest)| (record.client, latest))
            .collect())
    }

    pub(super) fn inspect_client(&self, slot: u32) -> Result<(Client, Option<Delivery>)> {
        let record = slot_record(
            &self.connection,
            slot,
            self.format,
            self.encryption.as_ref(),
        )?;
        let client = record.active_client()?;
        let latest = latest_for(&self.connection, &client)?;
        Ok((client, latest))
    }

    pub(super) fn pending(&self) -> Result<Option<Delivery>> {
        let client = self.connection.query_row(
            "SELECT clients.slot,generation,label,high_water FROM clients JOIN submissions USING (slot)
             WHERE state IN ('assigned','accepted') ORDER BY state = 'assigned' DESC, clients.slot LIMIT 1",
            [], |row| decode_client(row, self.encryption.as_ref()),
        ).optional().map_err(sql)?;
        match client {
            Some(client) => latest_for(&self.connection, &client),
            None => Ok(None),
        }
    }

    pub(super) fn admit(&mut self, submission: &Submission, request: &Request) -> Result<Delivery> {
        self.admit_or_fence(
            submission,
            Some(submission_bytes(submission, request)?),
            None,
        )
    }

    pub(super) fn reapply(
        &mut self,
        review: &ReviewedReapplication,
        submission: &Submission,
        request: &Request,
    ) -> Result<Delivery> {
        self.admit_or_fence(
            submission,
            Some(submission_bytes(submission, request)?),
            Some(review),
        )
    }

    pub(super) fn reapplication_taken(&self, review: u32) -> Result<bool> {
        Ok(reapplication(&self.connection, review)?.is_some())
    }

    pub(super) fn reapplication_delivery(
        &self,
        choice: &ReviewedReapplication,
    ) -> Result<ReapplicationDelivery> {
        let Some(bound) = reapplication(&self.connection, choice.review)? else {
            return Ok(ReapplicationDelivery::NotSubmitted);
        };
        if !bound.matches(choice) {
            return Err(format_error());
        }
        let retained = retained_reapplication(
            &self.connection,
            &bound.submission,
            self.encryption.as_ref(),
        )?;
        Ok(match retained {
            Some(delivery) => ReapplicationDelivery::Retained(delivery),
            None => ReapplicationDelivery::Superseded(bound.submission),
        })
    }

    pub(super) fn verify_reviewed_reapplications(
        &self,
        choices: &[ReviewedReapplication],
    ) -> Result<()> {
        for (number, bound) in reapplications(&self.connection)? {
            if !choices
                .iter()
                .any(|choice| choice.review == number && bound.matches(choice))
            {
                return Err(format_error());
            }
        }
        Ok(())
    }

    pub(super) fn resolve_or_fence(&mut self, submission: &Submission) -> Result<Delivery> {
        self.admit_or_fence(submission, None, None)
    }

    fn admit_or_fence(
        &mut self,
        submission: &Submission,
        bytes: Option<Vec<u8>>,
        review: Option<&ReviewedReapplication>,
    ) -> Result<Delivery> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let fresh_review = if let Some(review) = review {
            match reapplication(&tx, review.review)? {
                Some(bound)
                    if bound.submission != *submission
                        || bound.review_sha256 != review.review_sha256 =>
                {
                    return Err(reapplication_conflict());
                }
                Some(_) => return retained(&tx, submission, self.encryption.as_ref()),
                None => Some(review),
            }
        } else {
            None
        };
        let client = client_for(&tx, submission.client, FORMAT, self.encryption.as_ref())?;
        if let Some(found) = observe(&tx, &client, submission)? {
            if found.submission.sequence == submission.sequence {
                if fresh_review.is_some() {
                    return Err(reapplication_conflict());
                }
                return Ok(found);
            }
            if !matches!(
                found.state,
                DeliveryState::Fenced | DeliveryState::Acknowledged
            ) {
                return Err(Error::new(
                    "CLIENT_SUBMISSION_PENDING",
                    "resolve and acknowledge the previous submission first",
                ));
            }
            if found.submission.id == submission.id {
                return Err(conflict());
            }
        }
        let bytes = match (bytes, self.encryption.as_ref()) {
            (Some(body), Some(encryption)) => Some(encryption.seal_body(submission, body)?),
            (body, _) => body,
        };
        let (stored_state, state) = if let Some(bytes) = &bytes {
            let retained = tx
                .query_row(
                    "SELECT COALESCE(sum(length(body)), 0) FROM submissions",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(sql)?;
            if retained.saturating_add(bytes.len() as i64) > MAX_PENDING_BYTES {
                return Err(Error::new(
                    "GATEWAY_QUEUE_FULL",
                    "gateway pending body budget is full",
                ));
            }
            ("accepted", DeliveryState::Accepted)
        } else {
            ("fenced", DeliveryState::Fenced)
        };
        tx.execute("INSERT INTO submissions (slot,sequence,submission_id,sha256,state,body)
            VALUES (?1,?2,?3,?4,?5,?6)
            ON CONFLICT(slot) DO UPDATE SET sequence=excluded.sequence, submission_id=excluded.submission_id,
                sha256=excluded.sha256, state=excluded.state, body=excluded.body, engine_sequence=NULL, receipt=NULL",
            params![submission.client.slot, submission.sequence.to_be_bytes(), submission.id.as_str(), submission.sha256, stored_state, bytes],
        ).map_err(sql)?;
        tx.execute(
            "UPDATE clients SET high_water = ?1 WHERE slot = ?2",
            params![submission.sequence.to_be_bytes(), submission.client.slot],
        )
        .map_err(sql)?;
        if let Some(review) = fresh_review {
            tx.execute(
                "INSERT INTO workspace_reapplications VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    review.review,
                    submission.client.slot,
                    submission.client.generation.to_be_bytes(),
                    submission.sequence.to_be_bytes(),
                    submission.id.as_str(),
                    submission.sha256,
                    review.review_sha256,
                ],
            )
            .map_err(sql)?;
        }
        tx.commit().map_err(sql)?;
        Ok(Delivery {
            submission: submission.clone(),
            state,
            engine_sequence: None,
            receipt: None,
        })
    }

    pub(super) fn assign(&mut self, submission: &Submission) -> Result<Assignment> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let current = retained(&tx, submission, self.encryption.as_ref())?;
        let EnginePosition {
            producer,
            high_water,
            ..
        } = engine_position(&tx)?;
        let sequence = high_water.checked_add(1).ok_or_else(|| {
            Error::new(
                "GATEWAY_PRODUCER_EXHAUSTED",
                "gateway producer sequence is exhausted",
            )
        })?;
        match current.state {
            DeliveryState::Accepted => {
                let assigned = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM submissions WHERE state = 'assigned')",
                        [],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql)?;
                if assigned {
                    return Err(Error::new(
                        "GATEWAY_ASSIGNMENT_PENDING",
                        "resolve the previous engine assignment first",
                    ));
                }
                tx.execute("UPDATE submissions SET state = 'assigned', engine_sequence = ?1 WHERE slot = ?2",
                    params![sequence.to_be_bytes(), submission.client.slot]).map_err(sql)?;
            }
            DeliveryState::Assigned if current.engine_sequence == Some(sequence) => {}
            DeliveryState::Assigned => return Err(format_error()),
            _ => {
                return Err(Error::new(
                    "CLIENT_SUBMISSION_RESOLVED",
                    "submission already has a final disposition",
                ));
            }
        }
        let request = canonical_body(&tx, submission, self.encryption.as_ref())?;
        tx.commit().map_err(sql)?;
        Ok(Assignment {
            submission: submission.clone(),
            producer,
            sequence,
            request,
        })
    }

    pub(super) fn record_terminal(
        &mut self,
        assignment: &Assignment,
        receipt: Receipt,
    ) -> Result<Delivery> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let mut current = retained(&tx, &assignment.submission, self.encryption.as_ref())?;
        let EnginePosition {
            producer,
            high_water,
            ..
        } = engine_position(&tx)?;
        if current.engine_sequence != Some(assignment.sequence)
            || producer != assignment.producer
            || rowvane_core::durable::request_sha256(&assignment.request)?
                != assignment.submission.sha256
        {
            return Err(conflict());
        }
        if matches!(
            current.state,
            DeliveryState::Terminal | DeliveryState::Acknowledged
        ) {
            return if current.receipt.as_ref() == Some(&receipt) {
                Ok(current)
            } else {
                Err(conflict())
            };
        }
        if current.state != DeliveryState::Assigned
            || high_water.checked_add(1) != Some(assignment.sequence)
        {
            return Err(format_error());
        }
        if let Receipt::Rejected { code } = &receipt
            && (code.is_empty()
                || code.len() > 64
                || !code
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'))
        {
            return Err(Error::new(
                "GATEWAY_RECEIPT_INVALID",
                "engine rejection code is invalid",
            ));
        }
        let serialized = serde_json::to_string(&receipt).map_err(|_| format_error())?;
        tx.execute(
            "UPDATE submissions SET state = 'terminal', receipt = ?1 WHERE slot = ?2",
            params![serialized, assignment.submission.client.slot],
        )
        .map_err(sql)?;
        if matches!(receipt, Receipt::Committed(_)) {
            tx.execute(
                "UPDATE ledger SET producer_high_water = ?1, producer_sha256 = ?2, producer_receipt = ?3 WHERE id = 1",
                params![
                    assignment.sequence.to_be_bytes(),
                    assignment.submission.sha256,
                    serialized,
                ],
            )
            .map_err(sql)?;
        }
        tx.commit().map_err(sql)?;
        current.state = DeliveryState::Terminal;
        current.receipt = Some(receipt);
        Ok(current)
    }

    pub(super) fn acknowledge(&mut self, submission: &Submission) -> Result<Delivery> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let mut current = retained(&tx, submission, self.encryption.as_ref())?;
        match current.state {
            DeliveryState::Acknowledged | DeliveryState::Fenced => return Ok(current),
            DeliveryState::Terminal => {}
            _ => {
                return Err(Error::new(
                    "CLIENT_SUBMISSION_PENDING",
                    "a final receipt is not available to acknowledge",
                ));
            }
        }
        tx.execute(
            "UPDATE submissions SET state = 'acknowledged', body = NULL WHERE slot = ?1",
            [submission.client.slot],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)?;
        current.state = DeliveryState::Acknowledged;
        Ok(current)
    }
}

fn engine_position(connection: &Connection) -> Result<EnginePosition> {
    let (producer, registration_commit, high_water, last_sha256, receipt) = connection
        .query_row(
            "SELECT engine_producer,producer_registration_commit,producer_high_water,producer_sha256,producer_receipt
             FROM ledger WHERE id = 1 AND length(CAST(engine_producer AS BLOB)) = 36
             AND (producer_receipt IS NULL OR length(CAST(producer_receipt AS BLOB)) <= ?1)",
            [MAX_RECEIPT_BYTES],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<[u8; 8]>>(1)?.map(u64::from_be_bytes),
                    u64::from_be_bytes(row.get(2)?),
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            },
        )
        .optional().map_err(sql)?.ok_or_else(format_error)?;
    let last_receipt = receipt
        .map(|json| match serde_json::from_str::<Receipt>(&json) {
            Ok(Receipt::Committed(receipt))
                if receipt.commit.get() > 0
                    && receipt.changed_key_count <= receipt.operation_count =>
            {
                Ok(receipt)
            }
            _ => Err(format_error()),
        })
        .transpose()?;
    Ok(EnginePosition {
        producer: Id::new(&producer)?,
        registration_commit,
        high_water,
        last_sha256,
        last_receipt,
    })
}

fn canonical_body(
    connection: &Connection,
    submission: &Submission,
    encryption: Option<&LedgerCipher>,
) -> Result<Request> {
    let stored_limit = MAX_SUBMISSION_BYTES + if encryption.is_some() { 96 } else { 0 };
    let bytes = connection
        .query_row(
            "SELECT body FROM submissions WHERE slot = ?1 AND length(body) <= ?2",
            params![submission.client.slot, stored_limit as i64],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .map_err(sql)?;
    let bytes = match encryption {
        Some(encryption) => encryption.open_body(submission, &bytes)?,
        None => zeroize::Zeroizing::new(bytes),
    };
    if format!("{:x}", Sha256::digest(bytes.as_slice())) != submission.sha256 {
        return Err(format_error());
    }
    let request: Request = serde_json::from_slice(&bytes).map_err(|_| format_error())?;
    if request_bytes(&request)? != bytes.as_slice() {
        return Err(format_error());
    }
    Ok(request)
}

fn verify_contents(
    connection: &Connection,
    format: u32,
    encryption: Option<&LedgerCipher>,
) -> Result<()> {
    let check = connection
        .query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))
        .map_err(sql)?;
    let foreign = connection
        .query_row("PRAGMA foreign_key_check", [], |_| Ok(()))
        .optional()
        .map_err(sql)?;
    let bodies = connection
        .query_row(
            "SELECT COALESCE(sum(length(body)),0) FROM submissions",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(sql)?;
    let assignments = connection
        .query_row(
            "SELECT count(*) FROM submissions WHERE state = 'assigned'",
            [],
            |row| row.get::<_, u32>(0),
        )
        .map_err(sql)?;
    if check != "ok" || foreign.is_some() || bodies > MAX_PENDING_BYTES || assignments > 1 {
        return Err(format_error());
    }
    let engine = engine_position(connection)?;
    if engine
        .last_sha256
        .as_ref()
        .is_some_and(|sha256| !valid_digest(sha256))
    {
        return Err(format_error());
    }
    client_slots::verify_storage_lengths(
        connection,
        format,
        if encryption.is_some() { 224 } else { 128 },
    )?;
    let records = client_slots::inventory_records(connection, format, encryption)?;
    let mut operations = std::collections::BTreeSet::new();
    for record in &records {
        record.validate(format, &mut operations)?;
        let client = &record.client;
        if client.key.slot > MAX_CLIENTS
            || client.key.generation == 0
            || client.label.trim().is_empty()
            || client.label.len() > 128
        {
            return Err(format_error());
        }
        let Some(delivery) = latest_for(connection, client)? else {
            let unexpected = connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM submissions WHERE slot = ?1)",
                    [client.key.slot],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql)?;
            if unexpected {
                return Err(format_error());
            }
            continue;
        };
        if !valid_digest(&delivery.submission.sha256)
            || (record.retirement_id.is_some() && !client_slots::retirement_safe(delivery.state))
            || (delivery.state == DeliveryState::Assigned
                && engine.high_water.checked_add(1) != delivery.engine_sequence)
        {
            return Err(format_error());
        }
        if let Some(Receipt::Committed(receipt)) = &delivery.receipt {
            let sequence = delivery.engine_sequence.ok_or_else(format_error)?;
            let latest = engine.last_receipt.as_ref().ok_or_else(format_error)?;
            if sequence > engine.high_water
                || receipt.commit.get() == 0
                || receipt.commit > latest.commit
                || receipt.changed_key_count > receipt.operation_count
                || (sequence == engine.high_water
                    && (receipt != latest
                        || engine.last_sha256.as_deref() != Some(&delivery.submission.sha256)))
            {
                return Err(format_error());
            }
        }
        if matches!(
            delivery.state,
            DeliveryState::Accepted | DeliveryState::Assigned | DeliveryState::Terminal
        ) {
            canonical_body(connection, &delivery.submission, encryption)?;
        }
    }
    Ok(())
}

fn valid_digest(sha256: &str) -> bool {
    sha256.len() == 64
        && sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn submission_bytes(submission: &Submission, request: &Request) -> Result<Vec<u8>> {
    let bytes = bounded_request_bytes(request)?;
    if request_digest(&bytes) != submission.sha256 {
        return Err(Error::new(
            "CLIENT_DIGEST_MISMATCH",
            "submission digest does not match its typed request",
        ));
    }
    Ok(bytes)
}

pub(crate) fn submission_fingerprint(request: &Request) -> Result<String> {
    Ok(request_digest(&bounded_request_bytes(request)?))
}

fn request_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn bounded_request_bytes(request: &Request) -> Result<Vec<u8>> {
    let bytes = request_bytes(request)?;
    if bytes.len() > MAX_SUBMISSION_BYTES {
        return Err(Error::new(
            "GATEWAY_BODY_LIMIT",
            "canonical submission exceeds the gateway byte limit",
        ));
    }
    Ok(bytes)
}

struct BoundReapplication {
    submission: Submission,
    review_sha256: String,
}

impl BoundReapplication {
    fn matches(&self, choice: &ReviewedReapplication) -> bool {
        choice.review_sha256 == self.review_sha256
            && choice.new_request_sha256 == self.submission.sha256
            && choice.submission_id != self.submission.id
    }
}

fn reapplication(connection: &Connection, review: u32) -> Result<Option<BoundReapplication>> {
    let value = connection
        .query_row(
            "SELECT slot, generation, sequence, submission_id, sha256, review_sha256 FROM workspace_reapplications
            WHERE review = ?1 AND length(CAST(submission_id AS BLOB)) = 36
              AND length(CAST(sha256 AS BLOB)) = 64 AND length(CAST(review_sha256 AS BLOB)) = 64",
            [review],
            |row| {
                Ok((
                    row.get::<_, u32>(0)?,
                    u64::from_be_bytes(row.get(1)?),
                    u64::from_be_bytes(row.get(2)?),
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            },
        )
        .optional()
        .map_err(sql)?;
    value
        .map(|(slot, generation, sequence, id, sha256, review_sha256)| {
            if !(1..=MAX_CLIENTS).contains(&slot)
                || generation == 0
                || sequence == 0
                || !valid_digest(&sha256)
                || !valid_digest(&review_sha256)
            {
                return Err(format_error());
            }
            Ok(BoundReapplication {
                submission: Submission {
                    client: ClientKey { slot, generation },
                    sequence,
                    id: Id::new(&id)?,
                    sha256,
                },
                review_sha256,
            })
        })
        .transpose()
}

fn reapplications(connection: &Connection) -> Result<Vec<(u32, BoundReapplication)>> {
    let mut statement = connection
        .prepare("SELECT review FROM workspace_reapplications LIMIT 33")
        .map_err(sql)?;
    let rows = statement
        .query_map([], |row| row.get::<_, u32>(0))
        .map_err(sql)?;
    rows.map(|review| {
        let review = review.map_err(sql)?;
        if !(1..=32).contains(&review) {
            return Err(format_error());
        }
        Ok((
            review,
            reapplication(connection, review)?.ok_or_else(format_error)?,
        ))
    })
    .collect()
}

fn verify_reapplications(connection: &Connection, encryption: Option<&LedgerCipher>) -> Result<()> {
    for (_, bound) in reapplications(connection)? {
        retained_reapplication(connection, &bound.submission, encryption)?;
    }
    Ok(())
}

fn retained_reapplication(
    connection: &Connection,
    submission: &Submission,
    encryption: Option<&LedgerCipher>,
) -> Result<Option<Delivery>> {
    let slot = slot_record(connection, submission.client.slot, FORMAT, encryption)
        .map_err(|_| format_error())?
        .client;
    if slot.key.generation < submission.client.generation
        || (slot.key.generation == submission.client.generation
            && slot.high_water < submission.sequence)
    {
        return Err(format_error());
    }
    if slot.key != submission.client || slot.high_water != submission.sequence {
        return Ok(None);
    }
    let delivery = latest_for(connection, &slot)?.ok_or_else(format_error)?;
    if &delivery.submission != submission || delivery.state == DeliveryState::Fenced {
        return Err(format_error());
    }
    Ok(Some(delivery))
}

fn reapplication_conflict() -> Error {
    Error::new(
        "REAPPLICATION_CONFLICT",
        "the reviewed reapplication is already bound to a different submission",
    )
}

fn retained(
    connection: &Connection,
    key: &Submission,
    encryption: Option<&LedgerCipher>,
) -> Result<Delivery> {
    let client = client_for(connection, key.client, FORMAT, encryption)?;
    observe(connection, &client, key)?
        .filter(|delivery| delivery.submission.sequence == key.sequence)
        .ok_or_else(|| Error::new("SUBMISSION_NOT_FOUND", "gateway submission is not recorded"))
}

fn decode_client(
    row: &rusqlite::Row<'_>,
    encryption: Option<&LedgerCipher>,
) -> rusqlite::Result<Client> {
    let key = ClientKey {
        slot: row.get(0)?,
        generation: u64::from_be_bytes(row.get(1)?),
    };
    let label = if let Some(encryption) = encryption {
        let sealed: Vec<u8> = row.get(2)?;
        encryption
            .label_from_storage(key, &sealed)
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    2,
                    rusqlite::types::Type::Blob,
                    Box::new(error),
                )
            })?
    } else {
        row.get(2)?
    };
    Ok(Client {
        key,
        label,
        high_water: u64::from_be_bytes(row.get(3)?),
    })
}

fn observe(connection: &Connection, client: &Client, key: &Submission) -> Result<Option<Delivery>> {
    if !valid_digest(&key.sha256) {
        return Err(Error::new(
            "CLIENT_DIGEST_INVALID",
            "expected a lowercase SHA-256 digest",
        ));
    }
    if key.sequence == 0 || key.sequence < client.high_water {
        return Err(Error::new(
            "CLIENT_SEQUENCE_STALE",
            "submission sequence is older than the retained receipt",
        ));
    }
    if key.sequence > client.high_water.saturating_add(1) {
        return Err(Error::new(
            "CLIENT_SEQUENCE_GAP",
            "submission sequence skips the next available sequence",
        ));
    }
    let latest = latest_for(connection, client)?;
    if let Some(entry) = &latest
        && key.sequence == entry.submission.sequence
        && *key != entry.submission
    {
        return Err(conflict());
    }
    Ok(latest)
}

fn latest_for(connection: &Connection, client: &Client) -> Result<Option<Delivery>> {
    if client.high_water == 0 {
        return Ok(None);
    }
    let (sequence, id, sha256, state, engine_sequence, receipt) = connection
        .query_row(
            "SELECT sequence,submission_id,sha256,state,engine_sequence,receipt FROM submissions
             WHERE slot = ?1 AND length(CAST(submission_id AS BLOB)) = 36
             AND (receipt IS NULL OR length(CAST(receipt AS BLOB)) <= ?2)",
            params![client.key.slot, MAX_RECEIPT_BYTES],
            |row| {
                Ok((
                    u64::from_be_bytes(row.get(0)?),
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<[u8; 8]>>(4)?.map(u64::from_be_bytes),
                    row.get::<_, Option<String>>(5)?,
                ))
            },
        )
        .optional()
        .map_err(sql)?
        .ok_or_else(format_error)?;
    if sequence != client.high_water {
        return Err(format_error());
    }
    let submission = Submission {
        client: client.key,
        sequence,
        id: Id::new(&id)?,
        sha256,
    };
    Ok(Some(Delivery {
        submission,
        state: DeliveryState::from_storage(&state)?,
        engine_sequence,
        receipt: receipt
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(|_| format_error())?,
    }))
}

fn conflict() -> Error {
    Error::new(
        "GATEWAY_IDEMPOTENCY_CONFLICT",
        "gateway identity was reused with different content",
    )
}

fn private_file(path: &Path, create: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || !session::private(&metadata, 0o600) || metadata.nlink() != 1 {
        return Err(io::Error::other("gateway file is not private"));
    }
    session::require_no_extended_acl(&file)?;
    Ok(file)
}

fn storage(_error: io::Error) -> Error {
    Error::new(
        "GATEWAY_STORAGE",
        "delivery ledger needs private writable local storage",
    )
}

fn sql(_error: rusqlite::Error) -> Error {
    Error::new(
        "GATEWAY_STORAGE",
        "delivery ledger could not complete a database operation",
    )
}

fn format_error() -> Error {
    Error::new("GATEWAY_FORMAT", "delivery ledger format is unsupported")
}

pub(super) fn ledger_paths(
    directory: &GatewayDirectory,
    protected: bool,
) -> (PathBuf, [PathBuf; 3]) {
    let file = if protected {
        RESTORED_DATABASE.to_str().expect("fixed gateway file name")
    } else {
        LEDGER_FILE
    };
    let path = directory.path.join(file);
    let sidecars =
        ["-wal", "-shm", "-journal"].map(|suffix| directory.path.join(format!("{file}{suffix}")));
    (path, sidecars)
}

pub(super) fn check_ledger_presence(
    path: &Path,
    sidecars: &[PathBuf],
    required: bool,
) -> Result<()> {
    let absent = |path: &Path| {
        path.symlink_metadata()
            .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    };
    if absent(path) && (required || sidecars.iter().any(|path| !absent(path))) {
        return Err(missing_ledger());
    }
    Ok(())
}

pub(super) fn check_restore_guard(directory: &GatewayDirectory, protected: bool) -> Result<()> {
    match existing_file(directory, GATEWAY_GUARD, libc::O_RDONLY) {
        Ok(guard) if protected && matches!(guard.metadata().map_err(storage)?.len(), 0 | 64) => {
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound && !protected => Ok(()),
        _ => Err(Error::new(
            "GATEWAY_RESTORE_GUARD",
            "restored delivery ledger requires its paired engine and restore guard",
        )),
    }
}

fn missing_ledger() -> Error {
    Error::new(
        "GATEWAY_LEDGER_MISSING",
        "use the existing delivery ledger for this engine producer",
    )
}

#[cfg(test)]
mod tests;
