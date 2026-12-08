use super::record::{Artifact, Error, RecordReader, RecordWriter};
use argon2::{Algorithm, Argon2, Params, Version};
use zeroize::{Zeroize, Zeroizing};

const MAGIC: &[u8; 8] = b"RVNWRAP1";
const HEADER_BYTES: usize = 40;
const FILE_HEADER_BYTES: usize = 64;
pub(super) const KEY_BYTES: usize = 80;
const PACKET_BYTES: usize = HEADER_BYTES + FILE_HEADER_BYTES + 32 + KEY_BYTES;
const MEMORY_KIB: u32 = 65_536;
const PASSES: u32 = 3;
const LANES: u32 = 1;

pub(super) fn key_identity(packet: &[u8]) -> Result<([u8; 16], [u8; 16]), Error> {
    if packet.len() != PACKET_BYTES {
        return Err(Error::Length);
    }
    Ok((
        packet[HEADER_BYTES + 16..HEADER_BYTES + 32]
            .try_into()
            .unwrap(),
        packet[HEADER_BYTES + 32..HEADER_BYTES + 48]
            .try_into()
            .unwrap(),
    ))
}

fn parameters() -> [u8; 12] {
    let mut bytes = [0; 12];
    for (part, value) in bytes
        .as_chunks_mut::<4>()
        .0
        .iter_mut()
        .zip([MEMORY_KIB, PASSES, LANES])
    {
        *part = value.to_le_bytes();
    }
    bytes
}

fn wrapping_key(passphrase: &[u8], salt: &[u8]) -> Result<Zeroizing<[u8; 32]>, Error> {
    let mut key = Zeroizing::new([0; 32]);
    if passphrase.is_empty() || passphrase.len() > 4096 {
        return Err(Error::Length);
    }
    let params = Params::new(MEMORY_KIB, PASSES, LANES, Some(32)).map_err(|_| Error::Identity)?;
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_into(passphrase, salt, key.as_mut())
        .map_err(|_| Error::Authentication)?;
    Ok(key)
}

pub(super) fn wrap(
    instance: [u8; 16],
    key_id: [u8; 16],
    workspace_key: &[u8; KEY_BYTES],
    passphrase: &[u8],
) -> Result<Vec<u8>, Error> {
    let mut header = [0; HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    header[8..20].copy_from_slice(&parameters());
    getrandom::fill(&mut header[24..]).map_err(|_| Error::Entropy)?;
    let key = wrapping_key(passphrase, &header[24..])?;
    let mut writer = RecordWriter::fresh(Artifact::KeyWrap, instance, key_id, &key)?;
    let mut packet = Vec::with_capacity(PACKET_BYTES);
    packet.extend_from_slice(&header);
    packet.extend_from_slice(&writer.header());
    packet.extend_from_slice(&writer.seal(workspace_key, true, KEY_BYTES)?);
    Ok(packet)
}

pub(super) fn unwrap_key(
    packet: &[u8],
    instance: [u8; 16],
    key_id: [u8; 16],
    passphrase: &[u8],
) -> Result<Zeroizing<[u8; KEY_BYTES]>, Error> {
    if packet.len() != PACKET_BYTES {
        return Err(Error::Length);
    }
    if &packet[..8] != MAGIC || packet[8..20] != parameters() || packet[20..24] != [0; 4] {
        return Err(Error::Identity);
    }
    let key = wrapping_key(passphrase, &packet[24..HEADER_BYTES])?;
    let file = packet[HEADER_BYTES..HEADER_BYTES + FILE_HEADER_BYTES]
        .try_into()
        .unwrap();
    let mut reader = RecordReader::open(file, Artifact::KeyWrap, instance, key_id, &key)?;
    let (plaintext, final_record) =
        reader.unseal(&packet[HEADER_BYTES + FILE_HEADER_BYTES..], KEY_BYTES)?;
    let mut plaintext = Zeroizing::new(plaintext);
    if !final_record || plaintext.len() != KEY_BYTES {
        return Err(Error::Identity);
    }
    let mut workspace_key = Zeroizing::new([0; KEY_BYTES]);
    workspace_key.copy_from_slice(&plaintext);
    plaintext.zeroize();
    Ok(workspace_key)
}

#[test]
fn recovery_packet_requires_the_passphrase_and_its_requested_key_identity() {
    let instance = [21; 16];
    let key_id = [33; 16];
    let key = [45; KEY_BYTES];
    let packet = wrap(instance, key_id, &key, b"known fixture").unwrap();
    assert!(!packet.windows(key.len()).any(|part| part == key));
    assert_eq!(
        *unwrap_key(&packet, instance, key_id, b"known fixture").unwrap(),
        key
    );
    assert_eq!(
        unwrap_key(&packet, instance, key_id, b"wrong phrase").err(),
        Some(Error::Authentication),
    );
    let mut mismatched = packet.clone();
    mismatched[8] ^= 1;
    assert_eq!(
        unwrap_key(&mismatched, instance, key_id, b"known fixture").err(),
        Some(Error::Identity),
    );
}
