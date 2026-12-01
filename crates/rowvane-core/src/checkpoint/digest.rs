use super::format::*;
use crate::{
    Column, DataType, Error, Identifier, Result, Row, canonical,
    durable::{CheckpointSource, Id},
};
use serde::{Serialize, Serializer, ser::SerializeSeq};
use sha2::{Digest, Sha256};
pub(super) fn canonical_payload<T: Serialize + ?Sized>(value: &T, budget: u64) -> Result<Vec<u8>> {
    canonical::metrics::serialized(value, CAP, budget)?;
    let value = serde_json::to_value(value)
        .map_err(|_| Error::new("INVALID_VALUE", "cannot encode checkpoint record"))?;
    canonical::encode_journal(&value)
}
pub(super) fn seed(domain: &[u8], instance: &Id, cut: u64) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(identity(instance));
    hash.update(cut.to_le_bytes());
    hash
}
pub(super) fn logical_record(hash: &mut Sha256, kind: u16, payload: &[u8]) {
    hash.update(kind.to_le_bytes());
    hash.update((payload.len() as u64).to_le_bytes());
    hash.update(payload);
}
#[derive(Serialize)]
struct ColumnRef<'a> {
    name: &'a Identifier,
    #[serde(rename = "type")]
    data_type: DataType,
    nullable: bool,
}
struct SchemaRef<'a>(&'a [Column]);
impl Serialize for SchemaRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for column in self.0 {
            seq.serialize_element(&ColumnRef {
                name: &column.name,
                data_type: column.data_type,
                nullable: column.nullable,
            })?;
        }
        seq.end()
    }
}
#[derive(Serialize)]
struct ResultRef<'a> {
    multiplicity: String,
    values: &'a Row,
}
pub(super) fn derived(
    instance: &Id,
    state: CheckpointSource<'_>,
    version: Version,
    budget: u64,
) -> Result<String> {
    let mut hash = seed(version.derived_domain(), instance, state.commit());
    for (id, generation, columns, result) in state.database().checkpoint_views() {
        hash.update(identity(&Id::new(id)?));
        if version == Version::V2 {
            hash.update(generation.to_le_bytes());
        }
        let schema = canonical_payload(&SchemaRef(columns), budget)?;
        hash.update((schema.len() as u64).to_le_bytes());
        hash.update(&schema);
        drop(schema);
        hash.update((result.rows().len() as u64).to_le_bytes());
        for (row, weight) in result.rows() {
            if *weight <= 0 {
                return Err(corrupt());
            }
            let payload = canonical_payload(
                &ResultRef {
                    multiplicity: weight.to_string(),
                    values: row,
                },
                budget,
            )?;
            hash.update((payload.len() as u64).to_le_bytes());
            hash.update(&payload);
        }
    }
    Ok(format!("{:x}", hash.finalize()))
}
