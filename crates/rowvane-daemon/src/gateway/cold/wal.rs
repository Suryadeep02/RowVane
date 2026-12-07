use super::{GatewayDirectory, WAL, existing_file, io_error, resource};
use rowvane_core::{Error, Result};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
};

const SQLITE_WAL_VERSION: u32 = 3_007_000;
const SHM: &std::ffi::CStr = c"delivery.sqlite3-shm";

struct Witness {
    salt: [u8; 8],
    frame: u32,
    pages: u32,
    checksum: [u32; 2],
    backfilled: u32,
}

pub(super) fn verify_source(directory: &GatewayDirectory, byte_limit: u64) -> Result<()> {
    let witness = optional(directory, SHM)?
        .map(read_witness)
        .transpose()?
        .flatten();
    let Some(wal) = optional(directory, WAL)? else {
        return if witness.is_some_and(|known| known.frame != 0) {
            Err(corrupt())
        } else {
            Ok(())
        };
    };
    let bytes = wal.metadata().map_err(io_error)?.len();
    if bytes > byte_limit {
        return Err(resource());
    }
    if bytes == 0 {
        return if witness.is_some_and(|known| known.frame != 0) {
            Err(corrupt())
        } else {
            Ok(())
        };
    }
    verify_wal(wal, bytes, witness)
}

fn optional(directory: &GatewayDirectory, name: &std::ffi::CStr) -> Result<Option<File>> {
    match existing_file(directory, name, libc::O_RDONLY) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error(error)),
    }
}

// WAL-index headers are native-endian except for the raw eight-byte salt.
// The two copies may differ if the stopped process died while installing one.
fn read_witness(mut file: File) -> Result<Option<Witness>> {
    let mut bytes = [0; 100];
    exact(&mut file, &mut bytes)?;
    let backfilled = word(&bytes[96..], cfg!(target_endian = "big"));
    let a = decode_witness(&bytes[..48], backfilled)?;
    let b = decode_witness(&bytes[48..96], backfilled)?;
    match (a, b) {
        (Some(a), Some(b)) if a.salt == b.salt => Ok(Some(if a.frame >= b.frame { a } else { b })),
        (Some(a), Some(b)) if a.frame == 0 => Ok(Some(b)),
        (Some(a), Some(b)) if b.frame == 0 => Ok(Some(a)),
        (Some(_), Some(_)) => Err(corrupt()),
        (a, b) => Ok(a.or(b)),
    }
}

fn decode_witness(bytes: &[u8], backfilled: u32) -> Result<Option<Witness>> {
    if bytes[12] == 0 {
        return Ok(None);
    }
    let big = cfg!(target_endian = "big");
    if bytes[12] != 1
        || word(bytes, big) != SQLITE_WAL_VERSION
        || checksum([0, 0], &bytes[..40], big) != pair(&bytes[40..], big)
    {
        return Err(corrupt());
    }
    Ok(Some(Witness {
        salt: bytes[32..40].try_into().expect("fixed salt"),
        frame: word(&bytes[16..], big),
        pages: word(&bytes[20..], big),
        checksum: pair(&bytes[24..], big),
        backfilled,
    }))
}

fn verify_wal(mut file: File, bytes: u64, witness: Option<Witness>) -> Result<()> {
    let mut header = [0; 32];
    exact(&mut file, &mut header)?;
    let big = match word(&header, true) {
        0x377f0682 => false,
        0x377f0683 => true,
        _ => return Err(corrupt()),
    };
    let page_bytes = word(&header[8..], true) as usize;
    let mut sum = checksum([0, 0], &header[..24], big);
    if word(&header[4..], true) != SQLITE_WAL_VERSION
        || !page_bytes.is_power_of_two()
        || !(512..=65536).contains(&page_bytes)
        || sum != pair(&header[24..], true)
    {
        return Err(corrupt());
    }
    let salt = &header[16..24];
    let required = match witness {
        Some(known) if known.frame != 0 && salt == known.salt => Some(known),
        Some(known) if known.frame > known.backfilled => return Err(corrupt()),
        _ => None,
    };
    let frames = (bytes - 32) / (page_bytes as u64 + 24);
    if required
        .as_ref()
        .is_some_and(|known| u64::from(known.frame) > frames)
    {
        return Err(corrupt());
    }
    let mut page = [0; 65536];
    let mut frame = [0; 24];
    let mut stale_suffix = false;
    let mut committed = 0;
    for index in 1..=frames {
        exact(&mut file, &mut frame)?;
        if frame[8..16] != *salt {
            // SQLite may leave older, checkpointed frames at the end of a reset WAL.
            stale_suffix = true;
            file.seek(SeekFrom::Current(page_bytes as i64))
                .map_err(io_error)?;
            continue;
        }
        if stale_suffix || word(&frame, true) == 0 {
            return Err(corrupt());
        }
        exact(&mut file, &mut page[..page_bytes])?;
        sum = checksum(checksum(sum, &frame[..8], big), &page[..page_bytes], big);
        if sum != pair(&frame[16..], true) {
            return Err(corrupt());
        }
        let pages = word(&frame[4..], true);
        if pages != 0 {
            committed = index;
        }
        if required.as_ref().is_some_and(|known| {
            index == u64::from(known.frame)
                && (pages == 0 || pages != known.pages || sum != known.checksum)
        }) {
            return Err(corrupt());
        }
    }
    if required.is_some_and(|known| committed < u64::from(known.frame)) {
        return Err(corrupt());
    }
    Ok(())
}

fn checksum(mut sum: [u32; 2], bytes: &[u8], big: bool) -> [u32; 2] {
    let (pairs, remainder) = bytes.as_chunks::<8>();
    debug_assert!(remainder.is_empty());
    for pair in pairs {
        sum[0] = sum[0].wrapping_add(word(pair, big)).wrapping_add(sum[1]);
        sum[1] = sum[1]
            .wrapping_add(word(&pair[4..], big))
            .wrapping_add(sum[0]);
    }
    sum
}

fn pair(bytes: &[u8], big: bool) -> [u32; 2] {
    [word(bytes, big), word(&bytes[4..], big)]
}

fn word(bytes: &[u8], big: bool) -> u32 {
    let bytes = bytes[..4].try_into().expect("fixed SQLite word");
    if big {
        u32::from_be_bytes(bytes)
    } else {
        u32::from_le_bytes(bytes)
    }
}

fn exact(file: &mut File, bytes: &mut [u8]) -> Result<()> {
    file.read_exact(bytes).map_err(|error| {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            corrupt()
        } else {
            io_error(error)
        }
    })
}

fn corrupt() -> Error {
    Error::new(
        "CORRUPT_GATEWAY_WAL",
        "retained gateway WAL integrity does not match the stopped ledger",
    )
}
