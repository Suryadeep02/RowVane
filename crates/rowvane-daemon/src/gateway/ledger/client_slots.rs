use super::*;
use std::collections::BTreeSet;

const SLOT_QUERY: &str = "SELECT slot,generation,label,high_water,registration_id,legacy_registration_id,retirement_id FROM clients";
const LEGACY_SLOT_QUERY: &str =
    "SELECT slot,generation,label,high_water,registration_id,registration_id,NULL FROM clients";

fn slot_query(format: u32) -> &'static str {
    if format == 1 {
        LEGACY_SLOT_QUERY
    } else {
        SLOT_QUERY
    }
}

pub(in crate::gateway) struct SlotRecord {
    pub(in crate::gateway) client: Client,
    registration_id: String,
    legacy_registration_id: String,
    pub(in crate::gateway) retirement_id: Option<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::gateway) struct ClientRetirement {
    pub(in crate::gateway) key: ClientKey,
    pub(in crate::gateway) operation_id: Id,
    pub(in crate::gateway) last_sequence: u64,
    pub(in crate::gateway) last_request_sha256: Option<String>,
}

impl SlotRecord {
    pub(super) fn active_client(self) -> Result<Client> {
        if self.retirement_id.is_some() {
            return Err(vacant());
        }
        Ok(self.client)
    }

    pub(super) fn validate<'a>(
        &'a self,
        format: u32,
        operations: &mut BTreeSet<&'a str>,
    ) -> Result<()> {
        Id::new(&self.registration_id).map_err(|_| format_error())?;
        Id::new(&self.legacy_registration_id).map_err(|_| format_error())?;
        if let Some(id) = &self.retirement_id {
            Id::new(id).map_err(|_| format_error())?;
        }
        if (format == 1 && self.client.key.generation != 1)
            || ((self.client.key.generation == 1)
                != (self.registration_id == self.legacy_registration_id))
            || !operations.insert(&self.legacy_registration_id)
            || (self.registration_id != self.legacy_registration_id
                && !operations.insert(&self.registration_id))
        {
            return Err(format_error());
        }
        Ok(())
    }
}

pub(super) fn verify_storage_lengths(
    connection: &Connection,
    format: u32,
    label_limit: usize,
) -> Result<()> {
    let newer_columns = if format == 1 {
        ""
    } else {
        " OR legacy_registration_id IS NULL OR length(CAST(legacy_registration_id AS BLOB)) != 36
          OR (retirement_id IS NOT NULL AND length(CAST(retirement_id AS BLOB)) != 36)"
    };
    let query = format!("SELECT EXISTS(SELECT 1 FROM clients
        WHERE length(CAST(registration_id AS BLOB)) != 36 OR length(CAST(label AS BLOB)) > {label_limit}{newer_columns})");
    if connection
        .query_row(&query, [], |row| row.get::<_, bool>(0))
        .map_err(sql)?
    {
        return Err(format_error());
    }
    Ok(())
}

fn stale() -> Error {
    Error::new(
        "CLIENT_GENERATION_STALE",
        "gateway client generation differs",
    )
}

fn vacant() -> Error {
    Error::new("CLIENT_SLOT_VACANT", "gateway client slot is retired")
}

pub(super) fn retirement_safe(state: DeliveryState) -> bool {
    matches!(state, DeliveryState::Acknowledged | DeliveryState::Fenced)
}

pub(super) fn validate_label(label: &str) -> Result<()> {
    if label.trim().is_empty() || label.len() > 128 {
        return Err(Error::new(
            "CLIENT_LABEL_INVALID",
            "client label must use 1 to 128 UTF-8 bytes",
        ));
    }
    Ok(())
}

pub(super) fn create_index(connection: &Connection) -> Result<()> {
    connection
        .execute(
            "CREATE UNIQUE INDEX one_legacy_registration ON clients(legacy_registration_id)",
            [],
        )
        .map_err(sql)?;
    Ok(())
}

fn decode_slot(
    row: &rusqlite::Row<'_>,
    encryption: Option<&LedgerCipher>,
) -> rusqlite::Result<SlotRecord> {
    Ok(SlotRecord {
        client: decode_client(row, encryption)?,
        registration_id: row.get(4)?,
        legacy_registration_id: row.get(5)?,
        retirement_id: row.get(6)?,
    })
}

pub(super) fn inventory_records(
    connection: &Connection,
    format: u32,
    encryption: Option<&LedgerCipher>,
) -> Result<Vec<SlotRecord>> {
    let mut statement = connection.prepare(slot_query(format)).map_err(sql)?;
    let mut records = Vec::new();
    for row in statement
        .query_map([], |row| decode_slot(row, encryption))
        .map_err(sql)?
    {
        if records.len() == MAX_CLIENTS as usize {
            return Err(format_error());
        }
        records.push(row.map_err(sql)?);
    }
    records.sort_unstable_by_key(|record| record.client.key.slot);
    Ok(records)
}

pub(super) fn slot_record(
    connection: &Connection,
    slot: u32,
    format: u32,
    encryption: Option<&LedgerCipher>,
) -> Result<SlotRecord> {
    connection
        .query_row(
            &format!("{} WHERE slot = ?1", slot_query(format)),
            [slot],
            |row| decode_slot(row, encryption),
        )
        .optional()
        .map_err(sql)?
        .ok_or_else(|| Error::new("CLIENT_NOT_FOUND", "gateway client slot is not registered"))
}

pub(super) fn client_for(
    connection: &Connection,
    key: ClientKey,
    format: u32,
    encryption: Option<&LedgerCipher>,
) -> Result<Client> {
    let slot = slot_record(connection, key.slot, format, encryption)?;
    if slot.client.key != key {
        return Err(stale());
    }
    slot.active_client()
}

fn registration_record(
    connection: &Connection,
    operation: &Id,
    encryption: Option<&LedgerCipher>,
) -> Result<Option<SlotRecord>> {
    connection
        .query_row(
            &format!("{SLOT_QUERY} WHERE registration_id = ?1 OR legacy_registration_id = ?1"),
            [operation.as_str()],
            |row| decode_slot(row, encryption),
        )
        .optional()
        .map_err(sql)
}

pub(super) fn legacy_retry(
    connection: &Connection,
    operation: &Id,
    label: &str,
    encryption: Option<&LedgerCipher>,
) -> Result<Option<Client>> {
    let Some(record) = registration_record(connection, operation, encryption)? else {
        return Ok(None);
    };
    if record.client.key.generation != 1 {
        return Err(stale());
    }
    if record.client.label != label {
        return Err(conflict());
    }
    record.active_client().map(Some)
}

impl Ledger {
    pub(in crate::gateway) fn client_slots(&self) -> Result<Vec<(SlotRecord, Option<Delivery>)>> {
        inventory_records(&self.connection, self.format, self.encryption.as_ref())?
            .into_iter()
            .map(|slot| {
                let latest = latest_for(&self.connection, &slot.client)?;
                Ok((slot, latest))
            })
            .collect()
    }
    pub(in crate::gateway) fn retire(
        &mut self,
        key: ClientKey,
        operation: &Id,
        observed_sequence: u64,
        observed_sha256: Option<&str>,
    ) -> Result<ClientRetirement> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let slot = slot_record(&tx, key.slot, FORMAT, self.encryption.as_ref())?;
        if slot.client.key != key {
            return Err(stale());
        }
        let latest = latest_for(&tx, &slot.client)?;
        let current_sha256 = latest
            .as_ref()
            .map(|delivery| delivery.submission.sha256.as_str());
        if slot.client.high_water != observed_sequence || current_sha256 != observed_sha256 {
            return Err(Error::new(
                "CLIENT_RECEIPT_CHANGED",
                "retirement requires the latest observed sequence and digest",
            ));
        }
        if latest
            .as_ref()
            .is_some_and(|delivery| !retirement_safe(delivery.state))
        {
            return Err(Error::new(
                "CLIENT_SUBMISSION_PENDING",
                "resolve pending work and acknowledge its terminal receipt before retiring",
            ));
        }
        let receipt = ClientRetirement {
            key,
            operation_id: operation.clone(),
            last_sequence: observed_sequence,
            last_request_sha256: observed_sha256.map(str::to_owned),
        };
        if let Some(prior) = slot.retirement_id {
            return if prior == operation.as_str() {
                Ok(receipt)
            } else {
                Err(vacant())
            };
        }
        tx.execute(
            "UPDATE clients SET retirement_id = ?1 WHERE slot = ?2",
            params![operation.as_str(), key.slot],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)?;
        Ok(receipt)
    }

    pub(in crate::gateway) fn reuse(
        &mut self,
        key: ClientKey,
        operation: &Id,
        label: &str,
    ) -> Result<Client> {
        validate_label(label)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let slot = slot_record(&tx, key.slot, FORMAT, self.encryption.as_ref())?;
        if slot.client.key.generation > key.generation {
            return Err(stale());
        }
        if let Some(prior) = registration_record(&tx, operation, self.encryption.as_ref())? {
            if prior.client.key == key
                && key.generation > 1
                && prior.registration_id == operation.as_str()
                && prior.client.label == label
            {
                return prior.active_client();
            }
            return Err(conflict());
        }
        if slot.retirement_id.is_none() {
            return Err(Error::new(
                "CLIENT_SLOT_OCCUPIED",
                "gateway client slot has an active generation",
            ));
        }
        let next =
            slot.client.key.generation.checked_add(1).ok_or_else(|| {
                Error::new("COUNTER_OVERFLOW", "gateway client generation exhausted")
            })?;
        if key.generation != next {
            return Err(stale());
        }
        tx.execute("DELETE FROM submissions WHERE slot = ?1", [key.slot])
            .map_err(sql)?;
        tx.execute("UPDATE clients SET generation = ?1, registration_id = ?2, label = ?3, high_water = zeroblob(8), retirement_id = NULL WHERE slot = ?4",
            params![next.to_be_bytes(), operation.as_str(), stored_label(self.encryption.as_ref(), key, label)?, key.slot]).map_err(sql)?;
        tx.commit().map_err(sql)?;
        Ok(Client {
            key,
            label: label.to_owned(),
            high_water: 0,
        })
    }
}
