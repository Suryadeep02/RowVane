use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, StatusCode,
    body::Bytes,
    client::conn::http1,
    header::{self, HeaderValue},
};
use hyper_util::rt::TokioIo;
use rowvane_core::{Error, Result, durable::Id};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use std::{net::SocketAddr, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use zeroize::Zeroizing;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Session {
    api_major: u16,
    address: SocketAddr,
    bearer_token: String,
    run_id: Id,
}

pub(super) struct Client {
    address: SocketAddr,
    authorization: HeaderValue,
    pub(super) run_id: Id,
    pub(super) write_epoch: Option<Id>,
}

impl Client {
    pub(super) fn new(session: Session) -> Result<Self> {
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

    pub(super) async fn get<T: DeserializeOwned>(&self, route: &str) -> Result<T> {
        self.exchange(Method::GET, route, Vec::new()).await
    }

    pub(super) async fn post<T: DeserializeOwned>(&self, route: &str, body: &Value) -> Result<T> {
        let bytes = serde_json::to_vec(body).map_err(|_| protocol())?;
        self.exchange(Method::POST, route, bytes).await
    }

    async fn exchange<T: DeserializeOwned>(
        &self,
        method: Method,
        route: &str,
        bytes: Vec<u8>,
    ) -> Result<T> {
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
        let request = request
            .body(Full::new(Bytes::from(bytes)))
            .map_err(|_| protocol())?;
        let (code, bytes) = timeout(Duration::from_secs(10), async {
            let stream = TcpStream::connect(self.address)
                .await
                .map_err(|_| network())?;
            let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|_| network())?;
            let connection = tokio::spawn(connection);
            let response = async {
                let response = sender.send_request(request).await.map_err(|_| network())?;
                let code = response.status();
                let bytes = Limited::new(response.into_body(), 128 * 1024)
                    .collect()
                    .await
                    .map_err(|_| protocol())?
                    .to_bytes();
                Ok((code, bytes))
            }
            .await;
            connection.abort();
            response
        })
        .await
        .map_err(|_| network())??;
        let reply: Value = serde_json::from_slice(&bytes).map_err(|_| protocol())?;
        if code != StatusCode::OK {
            let code = reply["error"]["code"]
                .as_str()
                .filter(|code| {
                    !code.is_empty()
                        && code.len() <= 64
                        && code.bytes().all(|byte| {
                            byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                        })
                })
                .ok_or_else(protocol)?;
            let message = if code == "PRODUCER_LIMIT" {
                "producer slots are exhausted; reuse an existing client or explicitly free a slot"
            } else {
                "the daemon refused or could not complete this request"
            };
            return Err(Error::new(code, message));
        }
        if reply["run_id"].as_str() != Some(self.run_id.as_str()) {
            return Err(protocol());
        }
        serde_json::from_value(reply).map_err(|_| protocol())
    }
}

pub(super) fn is_digest(value: &str) -> bool {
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
