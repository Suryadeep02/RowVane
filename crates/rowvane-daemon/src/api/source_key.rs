use super::{PublishedRead, ReadCut, Reply, decode};
use crate::client_submit::Client;
use rowvane_core::{
    Error, Result, Value,
    durable::{DecimalU64, Id, SourceKeyCapacityProjection},
};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_KEY_REQUEST_BYTES: usize = 128 * 1024;
pub(crate) const CAPACITY_CAPABILITY: &str = "source_key_capacity_projection";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyRequest {
    expected: ReadCut,
    key: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CapacityRequest {
    pub(crate) expected: ReadCut,
    pub(crate) keys: Vec<Value>,
}

#[derive(Deserialize)]
struct CapacityReply {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    #[serde(flatten)]
    projection: SourceKeyCapacityProjection,
}

pub(crate) async fn project_capacity(
    client: &Client,
    source: &Id,
    request: &CapacityRequest,
) -> Result<SourceKeyCapacityProjection> {
    let route = format!("/api/v1/sources/{}/keys/capacity", source.as_str());
    let reply: CapacityReply = client.checked_post(&route, request).await?;
    if reply.instance_id != request.expected.instance_id
        || reply.run_id != request.expected.run_id
        || reply.published_commit != request.expected.published_commit
        || reply.projection.source_id != *source
        || reply.projection.unseen.len() != request.keys.len()
    {
        return Err(Error::new(
            "SOURCE_KEY_CUT_CHANGED",
            "source key capacity response changed cut or source",
        ));
    }
    Ok(reply.projection)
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

    pub(super) fn project_source_key_capacity(
        &self,
        run: &str,
        request_id: u64,
        source: &Id,
        body: &[u8],
    ) -> Result<Reply> {
        if body.len() > MAX_KEY_REQUEST_BYTES {
            return Err(Error::new(
                "INVALID_BODY",
                "source key capacity request exceeds its bound",
            ));
        }
        // Derived struct decoders may accept positional arrays at each nested level.
        let document: serde_json::Value = decode(body)?;
        let invalid = || {
            Error::new(
                "INVALID_BODY",
                "capacity projection needs an exact cut and typed key objects",
            )
        };
        if !document.is_object()
            || !document["expected"].is_object()
            || document["keys"]
                .as_array()
                .is_none_or(|keys| keys.iter().any(|key| !key.is_object()))
        {
            return Err(invalid());
        }
        let input: CapacityRequest = serde_json::from_value(document).map_err(|_| invalid())?;
        if !input.expected.matches(self, run) {
            return Err(Error::new(
                "SOURCE_KEY_CUT_CHANGED",
                "source key capacity read moved to a different cut",
            ));
        }
        self.state
            .source_key_capacity_projection(source, &input.keys)
            .map(|result| self.reply(run, request_id, result))
    }
}
