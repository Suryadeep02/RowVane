use crate::{
    api::{self, Envelope, Reply, Route},
    boundary::{self, Policy},
    events::Events,
    session::{self, Session},
};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited, combinators::UnsyncBoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Bytes, Incoming},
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
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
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
    bodies: Arc<Semaphore>,
    large_replies: Arc<Semaphore>,
    events: Arc<Events>,
    streams: Arc<Semaphore>,
}

impl Server {
    pub async fn bind(address: SocketAddr, data: &Path, runtime: &Path) -> io::Result<Self> {
        Self::bind_options(address, data, runtime, StoreOptions::default()).await
    }

    pub(crate) async fn bind_options(
        address: SocketAddr,
        data: &Path,
        runtime: &Path,
        options: StoreOptions,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(boundary::loopback(address)?).await?;
        let address = listener.local_addr()?;
        let store = EngineStore::open(data, options).map_err(io::Error::other)?;
        let session = session::start(runtime, data, address)?;
        let policy = Policy::new(address, session.bearer);
        let events = Arc::new(Events::new(
            store.published_commit(),
            session.run_id.clone(),
            store.instance_id().clone(),
        ));
        let (engine, owner) = api::start(store, Arc::clone(&events))?;
        let app = Arc::new(App {
            _session: session,
            policy,
            engine,
            ids: AtomicU64::new(0),
            bodies: Arc::new(Semaphore::new(16 * BODY_LIMIT)),
            large_replies: Arc::new(Semaphore::new(4)),
            events,
            streams: Arc::new(Semaphore::new(16)),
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

struct ReservedReply {
    bytes: Vec<u8>,
    _budget: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for ReservedReply {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl App {
    async fn respond(
        &self,
        request: Request<Incoming>,
    ) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let dispatched = match self.policy.allows(&request) {
            Err(StatusCode::UNAUTHORIZED) => Err(Reply::error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "a valid session capability is required",
                false,
            )),
            Err(status) => Err(Reply::error(
                status,
                "FORBIDDEN",
                "the request authority or origin was denied",
                false,
            )),
            Ok(()) if !boundary::is_health(&request) && !compatible_version(&request) => {
                Err(Reply::error(
                    StatusCode::CONFLICT,
                    "INCOMPATIBLE_API",
                    "use a client that supports API major 1",
                    false,
                ))
            }
            Ok(())
                if request.method() == Method::GET && request.uri().path() == "/api/v1/events" =>
            {
                match self.subscribe(&request, id) {
                    Ok(response) => return response,
                    Err(error) => Err(error),
                }
            }
            Ok(()) => self.dispatch(request, id).await,
        };
        let (reply, budget) = dispatched.unwrap_or_else(|error| (error, None));
        let (status, bytes) = reply.into_parts(id);
        let bytes = match budget {
            Some(budget) => Bytes::from_owner(ReservedReply {
                bytes,
                _budget: budget,
            }),
            None => Bytes::from(bytes),
        };
        response(
            id,
            status,
            "application/json",
            Full::new(bytes).boxed_unsync(),
        )
    }

    fn subscribe(
        &self,
        request: &Request<Incoming>,
        id: u64,
    ) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Reply> {
        if !request.body().is_end_stream() {
            return Err(Reply::error(
                StatusCode::BAD_REQUEST,
                "UNEXPECTED_BODY",
                "this route does not accept a body",
                false,
            ));
        }
        let permit = Arc::clone(&self.streams)
            .try_acquire_owned()
            .map_err(|_| overloaded())?;
        let body = self
            .events
            .subscribe(request.uri().query().unwrap_or(""), permit)
            .ok_or_else(|| {
                Reply::error(
                    StatusCode::CONFLICT,
                    "RESNAPSHOT_REQUIRED",
                    "fetch a current snapshot before subscribing",
                    false,
                )
            })?;
        Ok(response(
            id,
            StatusCode::OK,
            "application/x-ndjson",
            body.boxed_unsync(),
        ))
    }

    async fn dispatch(
        &self,
        request: Request<Incoming>,
        id: u64,
    ) -> Result<(Reply, Option<OwnedSemaphorePermit>), Reply> {
        if boundary::is_health(&request) {
            return Ok((Reply::ok(serde_json::json!({"alive":true})), None));
        }
        let Some(path) = request.uri().path_and_query().map(|path| path.as_str()) else {
            return Err(not_found());
        };
        let route = Route::parse(request.method(), path).ok_or_else(not_found)?;
        let reply_budget = if route.large_reply() {
            Some(
                Arc::clone(&self.large_replies)
                    .try_acquire_owned()
                    .map_err(|_| overloaded())?,
            )
        } else {
            None
        };
        let (body, body_budget) = if request.method() == Method::POST {
            self.collect(request).await?
        } else {
            if !request.body().is_end_stream() {
                return Err(Reply::error(
                    StatusCode::BAD_REQUEST,
                    "UNEXPECTED_BODY",
                    "this route does not accept a body",
                    false,
                ));
            }
            (Bytes::new(), None)
        };
        let (reply, response) = oneshot::channel();
        let envelope = Envelope {
            route,
            id,
            body,
            body_budget,
            reply_budget,
            reply,
        };
        match self.engine.try_send(envelope) {
            Ok(()) => response.await.map_err(|_| unavailable()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(overloaded()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(unavailable()),
        }
    }

    async fn collect(
        &self,
        request: Request<Incoming>,
    ) -> Result<(Bytes, Option<OwnedSemaphorePermit>), Reply> {
        let hint = request.body().size_hint();
        if hint.lower() > BODY_LIMIT as u64 {
            return Err(body_limit());
        }
        if request.body().is_end_stream() {
            return Ok((Bytes::new(), None));
        }
        let mut content_types = request.headers().get_all(header::CONTENT_TYPE).iter();
        if !content_types
            .next()
            .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"application/json"))
            || content_types.next().is_some()
        {
            return Err(Reply::error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "CONTENT_TYPE",
                "use application/json",
                false,
            ));
        }
        let capacity = hint
            .upper()
            .unwrap_or(BODY_LIMIT as u64)
            .min(BODY_LIMIT as u64) as u32;
        let mut permit = Arc::clone(&self.bodies)
            .try_acquire_many_owned(capacity)
            .map_err(|_| overloaded())?;
        let collection = timeout(
            BODY_TIME,
            Limited::new(request.into_body(), capacity as usize).collect(),
        )
        .await;
        let bytes = match collection {
            Err(_) => {
                return Err(Reply::error(
                    StatusCode::REQUEST_TIMEOUT,
                    "BODY_TIMEOUT",
                    "request body timed out",
                    true,
                ));
            }
            Ok(Err(e)) if e.is::<LengthLimitError>() => return Err(body_limit()),
            Ok(Err(_)) => {
                return Err(Reply::error(
                    StatusCode::BAD_REQUEST,
                    "INVALID_BODY",
                    "request body could not be read",
                    false,
                ));
            }
            Ok(Ok(body)) => body.to_bytes(),
        };
        let budget = permit.split(bytes.len());
        Ok((bytes, budget))
    }
}

fn compatible_version<B>(request: &Request<B>) -> bool {
    let mut versions = request.headers().get_all("x-rowvane-api-major").iter();
    versions.next().is_none_or(|value| value.as_bytes() == b"1") && versions.next().is_none()
}

fn response(
    id: u64,
    status: StatusCode,
    media_type: &str,
    body: UnsyncBoxBody<Bytes, Infallible>,
) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, media_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-content-type-options", "nosniff")
        .header("x-request-id", id.to_string())
        .body(body)
        .expect("static response headers")
}

fn body_limit() -> Reply {
    Reply::error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "REQUEST_LIMIT",
        "request exceeds the body limit",
        false,
    )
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
