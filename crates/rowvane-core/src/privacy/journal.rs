use super::record::{Artifact, Error, RecordReader, RecordWriter};
use crate::journal::{Frame, RecordKind};
use zeroize::Zeroizing;

pub(crate) const ENVELOPE_BYTES: usize = 96;

fn frame_binding(frame: &Frame) -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes[0] = match frame.kind {
        RecordKind::Catalog => 1,
        RecordKind::DataBatch => 2,
        RecordKind::ProducerRegistration => 3,
    };
    bytes[8..16].copy_from_slice(&frame.generation.to_le_bytes());
    bytes[16..24].copy_from_slice(&frame.commit.to_le_bytes());
    bytes[24..32].copy_from_slice(&frame.previous_commit.to_le_bytes());
    bytes
}

pub(super) fn protect(
    mut frame: Frame,
    key_id: [u8; 16],
    key: &[u8; 32],
    cap: usize,
) -> Result<Frame, Error> {
    let clear = Zeroizing::new(std::mem::take(&mut frame.payload));
    let allowed = cap.checked_sub(ENVELOPE_BYTES).ok_or(Error::Length)?;
    let mut writer = RecordWriter::fresh_bound(
        Artifact::Journal,
        frame.instance,
        key_id,
        key,
        frame_binding(&frame),
    )?;
    let sealed = writer.seal(&clear, true, allowed)?;
    frame
        .payload
        .try_reserve_exact(clear.len() + ENVELOPE_BYTES)
        .map_err(|_| Error::Length)?;
    frame.payload.extend_from_slice(&writer.header());
    frame.payload.extend_from_slice(&sealed);
    Ok(frame)
}

pub(super) fn recover(
    mut frame: Frame,
    key_id: [u8; 16],
    key: &[u8; 32],
    cap: usize,
) -> Result<Frame, Error> {
    if frame.payload.len() < ENVELOPE_BYTES || frame.payload.len() > cap {
        return Err(Error::Length);
    }
    let header = frame.payload[..64].try_into().unwrap();
    let mut reader = RecordReader::open_bound(
        header,
        Artifact::Journal,
        frame.instance,
        key_id,
        key,
        frame_binding(&frame),
    )?;
    let (payload, final_record) = reader.unseal(&frame.payload[64..], cap - ENVELOPE_BYTES)?;
    if !final_record {
        return Err(Error::Order);
    }
    frame.payload = payload;
    Ok(frame)
}
