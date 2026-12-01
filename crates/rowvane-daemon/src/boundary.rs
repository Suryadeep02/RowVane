use hyper::{
    Method, Request, StatusCode,
    header::{AUTHORIZATION, HOST, ORIGIN},
};
use std::{io, net::SocketAddr};
use subtle::ConstantTimeEq;

pub(crate) struct Policy {
    authority: String,
    origin: String,
    default_port_host: Option<String>,
    default_port_origin: Option<String>,
    bearer: [u8; 64],
}

impl Policy {
    pub(crate) fn new(address: SocketAddr, bearer: [u8; 64]) -> Self {
        let authority = address.to_string();
        let origin = format!("http://{authority}");
        let default_port_host = authority.strip_suffix(":80").map(str::to_owned);
        let default_port_origin = default_port_host
            .as_ref()
            .map(|host| format!("http://{host}"));
        Self {
            default_port_host,
            default_port_origin,
            authority,
            origin,
            bearer,
        }
    }

    pub(crate) fn check_origin<B>(&self, request: &Request<B>) -> Result<(), StatusCode> {
        let headers = request.headers();
        let uri = request.uri();
        let mut host = headers.get_all(HOST).iter();
        let mut origin = headers.get_all(ORIGIN).iter();
        let host_allowed = host.next().is_some_and(|value| {
            let bytes = value.as_bytes();
            bytes == self.authority.as_bytes()
                || self
                    .default_port_host
                    .as_ref()
                    .is_some_and(|host| bytes == host.as_bytes())
        });
        let origin_allowed = origin.next().is_none_or(|value| {
            let bytes = value.as_bytes();
            bytes == self.origin.as_bytes()
                || self
                    .default_port_origin
                    .as_ref()
                    .is_some_and(|origin| bytes == origin.as_bytes())
        });
        if uri.scheme().is_some()
            || uri.authority().is_some()
            || !host_allowed
            || host.next().is_some()
            || !origin_allowed
            || origin.next().is_some()
        {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(())
    }

    pub(crate) fn allows<B>(&self, request: &Request<B>) -> Result<(), StatusCode> {
        self.check_origin(request)?;
        if is_health(request) {
            return Ok(());
        }
        let mut auth = request.headers().get_all(AUTHORIZATION).iter();
        let Some(bearer) = auth
            .next()
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
        else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        if auth.next().is_some() || !bool::from(bearer.ct_eq(&self.bearer)) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(())
    }
}

pub(crate) fn is_health<B>(request: &Request<B>) -> bool {
    request.method() == Method::GET
        && request
            .uri()
            .path_and_query()
            .is_some_and(|path| path.as_str() == "/api/v1/health")
}

pub(crate) fn loopback(address: SocketAddr) -> io::Result<SocketAddr> {
    if !address.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "bind address must be numeric loopback",
        ));
    }
    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::{
        Method,
        header::{AUTHORIZATION, HOST, ORIGIN},
    };

    #[test]
    fn only_numeric_loopback_addresses_are_eligible_before_binding() {
        for good in ["127.0.0.1:0", "127.8.0.4:80", "[::1]:0"] {
            let address = good.parse().unwrap();
            assert_eq!(loopback(address).unwrap(), address);
        }
        for bad in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0", "[::ffff:127.0.0.1]:0"] {
            assert!(loopback(bad.parse().unwrap()).is_err());
        }
    }

    #[test]
    fn authority_origin_and_one_bearer_apply_to_reads_writes_and_streams() {
        let policy = Policy::new("127.0.0.1:8000".parse().unwrap(), [b'a'; 64]);
        let token = format!("Bearer {}", "a".repeat(64));
        for (method, path) in [
            (Method::GET, "/api/v1/status"),
            (Method::POST, "/api/v1/transactions"),
            (Method::GET, "/api/v1/events"),
        ] {
            let request = |origin: Option<&str>| {
                let mut builder = Request::builder()
                    .method(method.clone())
                    .uri(path)
                    .header(HOST, "127.0.0.1:8000");
                if let Some(origin) = origin {
                    builder = builder.header(ORIGIN, origin);
                }
                builder.body(()).unwrap()
            };
            let mut req = request(None);
            assert_eq!(policy.allows(&req), Err(StatusCode::UNAUTHORIZED));
            req.headers_mut()
                .insert(AUTHORIZATION, token.parse().unwrap());
            assert_eq!(policy.allows(&req), Ok(()));
            req.headers_mut()
                .append(AUTHORIZATION, token.parse().unwrap());
            assert_eq!(policy.allows(&req), Err(StatusCode::UNAUTHORIZED));

            for bad_origin in [
                "null",
                "http://localhost:8000",
                "http://127.0.0.1:8001",
                "https://127.0.0.1:8000",
            ] {
                let mut req = request(Some(bad_origin));
                req.headers_mut()
                    .insert(AUTHORIZATION, token.parse().unwrap());
                assert_eq!(policy.allows(&req), Err(StatusCode::FORBIDDEN));
            }
            let mut req = request(Some("http://127.0.0.1:8000"));
            req.headers_mut()
                .insert(AUTHORIZATION, token.parse().unwrap());
            assert_eq!(policy.allows(&req), Ok(()));
            req.headers_mut()
                .append(HOST, "127.0.0.1:8000".parse().unwrap());
            assert_eq!(policy.allows(&req), Err(StatusCode::FORBIDDEN));
        }
    }

    #[test]
    fn only_exact_get_health_is_public() {
        let policy = Policy::new("[::1]:8000".parse().unwrap(), [b'a'; 64]);
        for (method, path, expected) in [
            (Method::GET, "/api/v1/health", Ok(())),
            (
                Method::POST,
                "/api/v1/health",
                Err(StatusCode::UNAUTHORIZED),
            ),
            (
                Method::GET,
                "/api/v1/health?token=anything",
                Err(StatusCode::UNAUTHORIZED),
            ),
            (Method::GET, "/api/v1/ready", Err(StatusCode::UNAUTHORIZED)),
        ] {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .header(HOST, "[::1]:8000")
                .body(())
                .unwrap();
            assert_eq!(policy.allows(&req), expected);
        }
    }
    #[test]
    fn canonical_browser_authority_and_origin_work_on_default_http_port() {
        for (address, host) in [("127.0.0.1:80", "127.0.0.1"), ("[::1]:80", "[::1]")] {
            let policy = Policy::new(address.parse().unwrap(), [b'a'; 64]);
            let request = Request::builder()
                .uri("/api/v1/status")
                .header(HOST, host)
                .header(ORIGIN, format!("http://{host}"))
                .header(AUTHORIZATION, format!("Bearer {}", "a".repeat(64)))
                .body(())
                .unwrap();
            assert_eq!(policy.allows(&request), Ok(()));
        }
    }
}
