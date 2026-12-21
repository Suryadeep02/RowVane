use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1,
    header::{self, HeaderValue},
};
use hyper_util::rt::TokioIo;
use rowvane_core::{
    Error, Result, canonical,
    durable::{Id, SourceBatch},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{net::SocketAddr, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use zeroize::Zeroizing;

const JSON_LIMIT: usize = 128 * 1024;
const LARGE_REPLY_NODES: usize = 2_000_000;

enum JsonReply {
    Writer,
    Checked,
    Large,
    LongPost,
    LargePost,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Session {
    api_major: u16,
    address: SocketAddr,
    bearer_token: String,
    run_id: Id,
}

pub(crate) struct Client {
    address: SocketAddr,
    authorization: HeaderValue,
    pub(crate) run_id: Id,
    pub(crate) write_epoch: Option<Id>,
}

impl Client {
    pub(crate) fn new(session: Session) -> Result<Self> {
        let token = Zeroizing::new(session.bearer_token);
        if session.api_major != 1
            || !session.address.ip().is_loopback()
            || session.address.port() == 0
            || !is_digest(token.as_str())
        {
            return Err(Error::new(
                "CLIENT_SESSION",
                "expected a compatible loopback session",
            ));
        }
        let bearer = Zeroizing::new(format!("Bearer {}", token.as_str()));
        let mut authorization = HeaderValue::from_str(&bearer).map_err(|_| protocol())?;
        authorization.set_sensitive(true);
        Ok(Self {
            address: session.address,
            authorization,
            run_id: session.run_id,
            write_epoch: None,
        })
    }

    pub(crate) fn same_session(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.address == other.address
            && self.authorization == other.authorization
    }

    pub(super) async fn get<T: DeserializeOwned>(&self, route: &str) -> Result<T> {
        self.exchange(
            Method::GET,
            route,
            Vec::new(),
            JSON_LIMIT,
            JsonReply::Writer,
        )
        .await
    }

    pub(super) async fn post<T: DeserializeOwned>(&self, route: &str, body: &Value) -> Result<T> {
        let bytes = serde_json::to_vec(body).map_err(|_| protocol())?;
        self.exchange(Method::POST, route, bytes, JSON_LIMIT, JsonReply::Writer)
            .await
    }

    pub(crate) async fn checked_get<T: DeserializeOwned>(&self, route: &str) -> Result<T> {
        self.exchange(
            Method::GET,
            route,
            Vec::new(),
            JSON_LIMIT,
            JsonReply::Checked,
        )
        .await
    }

    pub(crate) async fn checked_catalog<T: DeserializeOwned>(&self) -> Result<T> {
        self.checked_get_large("/api/v1/catalog").await
    }

    pub(crate) async fn checked_get_large<T: DeserializeOwned>(&self, route: &str) -> Result<T> {
        self.exchange(
            Method::GET,
            route,
            Vec::new(),
            crate::api::LARGE_REPLY_BYTES,
            JsonReply::Large,
        )
        .await
    }

    pub(crate) async fn validate_query<T: DeserializeOwned>(&self, sql: &str) -> Result<T> {
        let bytes =
            serde_json::to_vec(&serde_json::json!({ "sql": sql })).map_err(|_| protocol())?;
        self.exchange(
            Method::POST,
            "/api/v1/queries/validate",
            bytes,
            crate::api::LARGE_REPLY_BYTES,
            JsonReply::Large,
        )
        .await
    }

    pub(crate) async fn preview_query<T: DeserializeOwned>(
        &self,
        sql: &str,
        expected: &crate::api::ReadCut,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(&serde_json::json!({"sql":sql,"expected":expected}))
            .map_err(|_| protocol())?;
        self.exchange(
            Method::POST,
            "/api/v1/queries/preview",
            bytes,
            crate::api::query_preview::MAX_QUERY_PREVIEW_BYTES,
            JsonReply::Large,
        )
        .await
    }

    pub(crate) async fn checked_post<T: DeserializeOwned>(
        &self,
        route: &str,
        request: &impl Serialize,
    ) -> Result<T> {
        self.checked_post_bounded(route, request, JSON_LIMIT).await
    }

    pub(crate) async fn checked_post_bounded<T: DeserializeOwned>(
        &self,
        route: &str,
        request: &impl Serialize,
        limit: usize,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(request).map_err(|_| protocol())?;
        self.exchange(Method::POST, route, bytes, limit, JsonReply::Checked)
            .await
    }

    pub(crate) async fn inspect_table<T: DeserializeOwned>(
        &self,
        table: &rowvane_core::durable::Id,
        request: &crate::api::table_inspection::Request,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(request).map_err(|_| protocol())?;
        self.exchange(
            Method::POST,
            &format!("/api/v1/tables/{}/inspect", table.as_str()),
            bytes,
            crate::api::table_inspection::MAX_REPLY_BYTES,
            JsonReply::Large,
        )
        .await
    }

    pub(crate) async fn checked_long_post<T: DeserializeOwned>(
        &self,
        route: &str,
        request: &impl Serialize,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(request).map_err(|_| protocol())?;
        self.exchange(Method::POST, route, bytes, JSON_LIMIT, JsonReply::LongPost)
            .await
    }

    pub(crate) async fn submit_source_batch<T: DeserializeOwned>(
        &self,
        batch: &SourceBatch,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(batch).map_err(|_| protocol())?;
        // Each receipt outcome is smaller than even the shortest typed source event.
        self.exchange(
            Method::POST,
            "/api/v1/source-batches",
            bytes,
            crate::transport::BODY_LIMIT,
            JsonReply::LargePost,
        )
        .await
    }

    pub(crate) async fn open_snapshot(
        &self,
        route: &str,
        after_write: Option<&crate::write_proof::WriteProof>,
        after_source: Option<Value>,
        include_lineage: bool,
    ) -> Result<Value> {
        let mut input = match after_write {
            Some(proof) => serde_json::json!({"page_size":"1", "after_write":proof}),
            None => serde_json::json!({"page_size":"1"}),
        };
        if let Some(source) = after_source {
            input["after_source"] = source;
        }
        if include_lineage {
            input["include_lineage"] = serde_json::json!(true);
        }
        self.exchange(
            Method::POST,
            route,
            serde_json::to_vec(&input).map_err(|_| protocol())?,
            crate::api::LARGE_REPLY_BYTES,
            JsonReply::Checked,
        )
        .await
    }

    pub(crate) async fn delete(&self, route: &str) -> Result<()> {
        self.exchange::<Value>(
            Method::DELETE,
            route,
            Vec::new(),
            JSON_LIMIT,
            JsonReply::Checked,
        )
        .await
        .map(|_| ())
    }

    pub(crate) async fn open_report_snapshots(&self, request: &Value) -> Result<Value> {
        self.exchange(
            Method::POST,
            crate::snapshot_export::REPORT_SNAPSHOTS_ROUTE,
            serde_json::to_vec(request).map_err(|_| protocol())?,
            crate::api::LARGE_REPLY_BYTES,
            JsonReply::Large,
        )
        .await
    }

    pub(crate) async fn get_ndjson(
        &self,
        route: &str,
        confirm_plaintext: bool,
    ) -> Result<(Incoming, ConnectionTask)> {
        self.ndjson(Method::GET, route, Vec::new(), confirm_plaintext)
            .await
    }

    pub(crate) async fn post_ndjson(
        &self,
        route: &str,
        body: &impl Serialize,
        confirm_plaintext: bool,
    ) -> Result<(Incoming, ConnectionTask)> {
        let bytes = serde_json::to_vec(body).map_err(|_| protocol())?;
        self.ndjson(Method::POST, route, bytes, confirm_plaintext)
            .await
    }

    async fn ndjson(
        &self,
        method: Method,
        route: &str,
        bytes: Vec<u8>,
        confirm_plaintext: bool,
    ) -> Result<(Incoming, ConnectionTask)> {
        let request = self.request(method, route, bytes, confirm_plaintext)?;
        let (response, connection) = self.receive(request).await?;
        if response.status() != StatusCode::OK {
            let (_, bytes) = json_body(response, JSON_LIMIT).await?;
            return Err(refusal(&bytes)?);
        }
        if response.headers().get(header::CONTENT_TYPE)
            != Some(&HeaderValue::from_static("application/x-ndjson"))
        {
            return Err(protocol());
        }
        Ok((response.into_body(), connection))
    }

    fn request(
        &self,
        method: Method,
        route: &str,
        bytes: Vec<u8>,
        confirm_plaintext: bool,
    ) -> Result<Request<Full<Bytes>>> {
        let mut request = Request::builder()
            .method(method)
            .uri(route)
            .header(header::HOST, self.address.to_string())
            .header(header::AUTHORIZATION, self.authorization.clone())
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONNECTION, "close");
        if let Some(epoch) = &self.write_epoch {
            request = request.header("x-rowvane-write-epoch", epoch.as_str());
        }
        if confirm_plaintext {
            request = request.header("x-rowvane-plaintext-export", "yes");
        }
        request
            .body(Full::new(Bytes::from(bytes)))
            .map_err(|_| protocol())
    }

    async fn receive(
        &self,
        request: Request<Full<Bytes>>,
    ) -> Result<(Response<Incoming>, ConnectionTask)> {
        let stream = TcpStream::connect(self.address)
            .await
            .map_err(|_| network())?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|_| network())?;
        let connection = ConnectionTask(tokio::spawn(connection).abort_handle());
        let response = sender.send_request(request).await.map_err(|_| network())?;
        Ok((response, connection))
    }

    async fn exchange<T: DeserializeOwned>(
        &self,
        method: Method,
        route: &str,
        bytes: Vec<u8>,
        limit: usize,
        encoding: JsonReply,
    ) -> Result<T> {
        let request = self.request(method, route, bytes, false)?;
        let wait = if matches!(encoding, JsonReply::LongPost | JsonReply::LargePost) {
            // Leave time for the daemon to finish staging and return its bounded response.
            crate::transport::REQUEST_TIME + Duration::from_secs(5)
        } else {
            Duration::from_secs(10)
        };
        let (code, bytes) = timeout(wait, async {
            let (response, _connection) = self.receive(request).await?;
            json_body(response, limit).await
        })
        .await
        .map_err(|_| network())??;
        if code != StatusCode::OK {
            return Err(refusal(&bytes)?);
        }
        let reply = parse_reply(&bytes, limit, encoding)?;
        if reply["run_id"].as_str() != Some(self.run_id.as_str()) {
            return Err(protocol());
        }
        serde_json::from_value(reply).map_err(|_| protocol())
    }
}

fn parse_reply(bytes: &[u8], limit: usize, encoding: JsonReply) -> Result<Value> {
    if matches!(encoding, JsonReply::Writer) {
        return serde_json::from_slice(bytes).map_err(|_| protocol());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| protocol())?;
    match encoding {
        JsonReply::Large | JsonReply::LargePost => {
            canonical::parse_json_with_limits(text, limit, LARGE_REPLY_NODES)
        }
        _ => canonical::parse_json_with_byte_limit(text, limit),
    }
    .map_err(|_| protocol())
}

pub(crate) struct ConnectionTask(tokio::task::AbortHandle);

impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn json_body(response: Response<Incoming>, limit: usize) -> Result<(StatusCode, Bytes)> {
    let code = response.status();
    let bytes = Limited::new(response.into_body(), limit)
        .collect()
        .await
        .map_err(|_| protocol())?
        .to_bytes();
    Ok((code, bytes))
}

fn refusal(bytes: &[u8]) -> Result<Error> {
    let reply: Value = serde_json::from_slice(bytes).map_err(|_| protocol())?;
    let code = reply["error"]["code"]
        .as_str()
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        })
        .ok_or_else(protocol)?;
    let message = if code == "PRODUCER_LIMIT" {
        "producer slots are exhausted; reuse an existing client or explicitly free a slot"
    } else {
        "the daemon refused or could not complete this request"
    };
    Ok(Error::new(code, message))
}

pub(crate) fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn protocol() -> Error {
    Error::new(
        "CLIENT_PROTOCOL",
        "the daemon returned an incompatible or incomplete response",
    )
}

fn network() -> Error {
    Error::new(
        "CLIENT_NETWORK",
        "the daemon connection did not complete; check for a retained request",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn checked_source_inventory_fits_at_maximum_counter_width() {
        use rowvane_core::durable::{
            DecimalU64, SourceInventoryEntry, SourceMode, SourcePartitionSummary, SourceRetention,
        };

        let id = Id::new("59a9b02d-b929-412b-98fc-000000000000").unwrap();
        let max = DecimalU64::new(u64::MAX);
        let sources = (0..32)
            .map(|_| SourceInventoryEntry {
                source_id: &id,
                table_id: &id,
                epoch: max,
                schema_version: max,
                // Use the longest serialized value from each enum.
                mode: SourceMode::ArrivalOrder,
                retention: SourceRetention::WindowOnly,
                partitions: (0..32)
                    .map(|partition| SourcePartitionSummary {
                        partition,
                        high_water: max,
                        partition_ended: false,
                        control_sequence: max,
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        let encoded = serde_json::to_vec(&json!({
            "instance_id": id,
            "run_id": id,
            "published_commit": max,
            "request_id": u64::MAX.to_string(),
            "sources": sources,
        }))
        .unwrap();
        assert!(encoded.len() <= JSON_LIMIT);
        let reply = parse_reply(&encoded, JSON_LIMIT, JsonReply::Checked).unwrap();
        assert_eq!(reply["sources"].as_array().unwrap().len(), 32);
    }

    #[test]
    fn checked_catalog_accepts_metadata_larger_than_a_request_and_rejects_duplicates() {
        let columns = (0..2510)
            .map(|index| {
                json!({
                    "column_id": format!("59a9b02d-b929-412b-98fc-{index:012x}"),
                    "name": format!("field_{index}"),
                    "type": "int64",
                    "nullable": false
                })
            })
            .collect::<Vec<_>>();
        let operations = vec![json!({"definition":{"columns":columns}}); 16];
        let encoded = serde_json::to_vec(&json!({"operations":operations})).unwrap();
        let limit = crate::api::LARGE_REPLY_BYTES;
        assert!(encoded.len() < limit);
        assert!(parse_reply(&encoded, limit, JsonReply::Checked).is_err());
        assert_eq!(
            parse_reply(&encoded, limit, JsonReply::Large).unwrap()["operations"]
                .as_array()
                .unwrap()
                .len(),
            16
        );
        assert!(
            parse_reply(
                br#"{"operations":[],"operations":[]}"#,
                limit,
                JsonReply::Large
            )
            .is_err()
        );
    }
}
