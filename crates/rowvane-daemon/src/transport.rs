use crate::{
    api::{self, Envelope, Reply, Route},
    boundary::{self, Policy},
    session::{self, Session},
};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use rowvane_core::storage::{EngineStore, StoreOptions};
use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};

const BODY_LIMIT: usize = 1_048_576;
const BODY_TIME: Duration = Duration::from_secs(5);
const REQUEST_TIME: Duration = Duration::from_secs(45);

pub struct Server {
    listener: TcpListener,
    address: SocketAddr,
    app: Arc<App>,
    owner: thread::JoinHandle<()>,
}

struct App {
    _session: Session,
    policy: Policy,
    engine: mpsc::Sender<Envelope>,
    ids: AtomicU64,
    bodies: Semaphore,
}

impl Server {
    pub async fn bind(address: SocketAddr, data: &Path, runtime: &Path) -> io::Result<Self> {
        let listener = TcpListener::bind(boundary::loopback(address)?).await?;
        let address = listener.local_addr()?;
        let store = EngineStore::open(data, StoreOptions::default()).map_err(io::Error::other)?;
        let session = session::start(runtime, data, address)?;
        let policy = Policy::new(address, session.bearer);
        let (engine, owner) = api::start(store, session.run_id.clone())?;
        let app = Arc::new(App {
            _session: session,
            policy,
            engine,
            ids: AtomicU64::new(0),
            bodies: Semaphore::new(16),
        });
        Ok(Self {
            listener,
            address,
            app,
            owner,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    pub async fn run(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let Self {
            listener,
            app,
            owner,
            ..
        } = self;
        let mut tasks = JoinSet::new();
        let mut shutdown = std::pin::pin!(shutdown);
        let result = loop {
            tokio::select! {
                _ = &mut shutdown => break Ok(()),
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                next = listener.accept(), if tasks.len() < 64 => {
                    let (stream, peer) = match next { Ok(next) => next, Err(error) => break Err(error) };
                    if !peer.ip().is_loopback() { continue; }
                    let app = Arc::clone(&app);
                    tasks.spawn(async move {
                        let conn = http1::Builder::new()
                            .keep_alive(false)
                            .max_buf_size(16_384)
                            .max_header_size(8192)
                            .max_headers(32)
                            .timer(TokioTimer::new())
                            .header_read_timeout(BODY_TIME)
                            .serve_connection(TokioIo::new(stream), service_fn(move |request| {
                                let app = Arc::clone(&app);
                                async move { Ok::<_, Infallible>(app.respond(request).await) }
                            }));
                        let _ = timeout(REQUEST_TIME, conn).await;
                    });
                }
            }
        };
        drop(listener);
        tasks.shutdown().await;
        drop(app);
        tokio::task::spawn_blocking(move || owner.join())
            .await
            .map_err(io::Error::other)?
            .map_err(|_| io::Error::other("engine thread stopped unexpectedly"))?;
        result
    }
}

impl App {
    async fn respond(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let mut reply = self.dispatch(request).await;
        reply.value["request_id"] = serde_json::Value::String(id.to_string());
        let bytes = serde_json::to_vec(&reply.value).expect("JSON reply");
        Response::builder()
            .status(reply.status)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CACHE_CONTROL, "no-store")
            .header("x-content-type-options", "nosniff")
            .header("x-request-id", id.to_string())
            .body(Full::new(Bytes::from(bytes)))
            .expect("static response headers")
    }

    async fn dispatch(&self, request: Request<Incoming>) -> Reply {
        if let Err(status) = self.policy.allows(&request) {
            return if status == StatusCode::UNAUTHORIZED {
                Reply::error(
                    status,
                    "UNAUTHORIZED",
                    "a valid session capability is required",
                    false,
                )
            } else {
                Reply::error(
                    status,
                    "FORBIDDEN",
                    "the request authority or origin was denied",
                    false,
                )
            };
        }
        if boundary::is_health(&request) {
            return Reply::ok(serde_json::json!({"alive":true}));
        }
        if request.method() == Method::POST {
            let Ok(_slot) = self.bodies.try_acquire() else {
                return overloaded();
            };
            let collection = timeout(
                BODY_TIME,
                Limited::new(request.into_body(), BODY_LIMIT).collect(),
            )
            .await;
            return match collection {
                Err(_) => Reply::error(
                    StatusCode::REQUEST_TIMEOUT,
                    "BODY_TIMEOUT",
                    "request body timed out",
                    true,
                ),
                Ok(Err(e)) if e.is::<LengthLimitError>() => Reply::error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "REQUEST_LIMIT",
                    "request exceeds the body limit",
                    false,
                ),
                Ok(Err(_)) => Reply::error(
                    StatusCode::BAD_REQUEST,
                    "INVALID_BODY",
                    "request body could not be read",
                    false,
                ),
                Ok(Ok(_)) => not_found(),
            };
        }
        let route = match (
            request.method(),
            request.uri().path_and_query().map(|path| path.as_str()),
        ) {
            (&Method::GET, Some("/api/v1/status")) => Route::Status,
            (&Method::GET, Some("/api/v1/ready")) => Route::Ready,
            _ => return not_found(),
        };
        let (reply, response) = oneshot::channel();
        match self.engine.try_send(Envelope { route, reply }) {
            Ok(()) => response.await.unwrap_or_else(|_| unavailable()),
            Err(mpsc::error::TrySendError::Full(_)) => overloaded(),
            Err(mpsc::error::TrySendError::Closed(_)) => unavailable(),
        }
    }
}

fn overloaded() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "QUEUE_FULL",
        "the engine queue is full",
        true,
    )
}
fn unavailable() -> Reply {
    Reply::error(
        StatusCode::SERVICE_UNAVAILABLE,
        "NOT_READY",
        "the engine is unavailable",
        true,
    )
}
fn not_found() -> Reply {
    Reply::error(
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
        "no such API route",
        false,
    )
}
