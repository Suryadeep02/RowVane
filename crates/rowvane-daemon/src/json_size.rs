use serde::Serialize;
use std::io;

/// Measure JSON without allocating a second copy. Stop at the caller's bound.
pub(crate) fn wire_size(value: &(impl Serialize + ?Sized), limit: usize) -> Option<usize> {
    let mut count = ByteCount { remaining: limit };
    serde_json::to_writer(&mut count, value).ok()?;
    Some(limit - count.remaining)
}

struct ByteCount {
    remaining: usize,
}

impl io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("JSON exceeds byte limit"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
