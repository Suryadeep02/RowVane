use super::{PublishedRead, ReadCut, Reply, decode};
use rowvane_core::{Error, Result, Value, durable::Id};
use serde::Deserialize;

const MAX_KEY_REQUEST_BYTES: usize = 128 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyRequest {
    expected: ReadCut,
    key: Value,
}

impl PublishedRead {
    pub(super) fn inspect_source_key(
        &self,
        run: &str,
        request_id: u64,
        source: &Id,
        body: &[u8],
    ) -> Result<Reply> {
        if body.len() > MAX_KEY_REQUEST_BYTES {
            return Err(Error::new(
                "INVALID_BODY",
                "source key request exceeds its bound",
            ));
        }
        let input: KeyRequest = decode(body)?;
        if !input.expected.matches(self, run) {
            return Err(Error::new(
                "SOURCE_KEY_CUT_CHANGED",
                "source key read moved to a different cut",
            ));
        }
        self.state
            .inspect_source_key(source, &input.key)
            .map(|result| self.reply(run, request_id, result))
    }
}
