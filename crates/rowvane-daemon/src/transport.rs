use crate::{
    api::{self, AdmissionError, EngineAccess, EngineTask, Envelope, Reply, Route, Startup},
    boundary::{self, Policy},
    console::{CONTENT_POLICY, ConsoleAssets},
    doctor::live::{self, Lifecycle},
    events::ChunkBody,
    gateway::{GatewayDirectory, contains_directory, workspace_restore_marker},
    session::{self, Session},
};
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Bytes, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use rowvane_core::{
    durable::Id,
    storage::{EngineStore, StoreOptions},
};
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
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinSet,
    time::timeout,
};

pub(crate) const BODY_LIMIT: usize = 1_048_576;
const BODY_TIME: Duration = Duration::from_secs(5);
pub(crate) const REQUEST_TIME: Duration = Duration::from_secs(45);

pub struct Server {
    listener: TcpListener,
    address: SocketAddr,
    app: Arc<App>,
    owner: thread::JoinHandle<()>,
}

struct App {
    session: Session,
    gateway_directory: Option<Arc<GatewayDirectory>>,
    policy: Policy,
    console: Option<ConsoleAssets>,
    engine: mpsc::Sender<Envelope>,
    engine_access: Arc<EngineAccess>,
    ids: AtomicU64,
    bodies: Arc<Semaphore>,
    large_replies: Arc<Semaphore>,
    startup: watch::Receiver<Startup>,
    streams: Arc<Semaphore>,
    exports: Arc<Semaphore>,
    doctor_reads: Arc<Semaphore>,
}

impl Server {
    pub async fn bind(address: SocketAddr, data: &Path, runtime: &Path) -> io::Result<Self> {
        Self::bind_options(address, data, runtime, None, None, StoreOptions::default()).await
    }

    pub async fn bind_gateway(
        address: SocketAddr,
        data: &Path,
        runtime: &Path,
        gateway: &Path,
    ) -> io::Result<Self> {
        Self::bind_options(
            address,
            data,
            runtime,
            None,
            Some(gateway),
            StoreOptions::default(),
        )
        .await
    }

    /// Bind a loopback server with the selected storage and delivery options.
    pub async fn bind_options(
        address: SocketAddr,
        data: &Path,
        runtime: &Path,
        console_dir: Option<&Path>,
        gateway_dir: Option<&Path>,
        options: StoreOptions,
    ) -> io::Result<Self> {
        Self::bind_workspace(
            address,
            data,
            runtime,
            console_dir,
            gateway_dir,
            options,
            None,
        )
        .await
    }

    pub(crate) async fn bind_workspace(
        address: SocketAddr,
        data: &Path,
        runtime: &Path,
        console_dir: Option<&Path>,
        gateway_dir: Option<&Path>,
        options: StoreOptions,
        instance: Option<rowvane_core::durable::Id>,
    ) -> io::Result<Self> {
        let data_path = data.to_owned();
        Self::bind_with(
            address,
            data,
            runtime,
            console_dir,
            gateway_dir,
            move || match instance {
                Some(expected) => {
                    EngineStore::open_expected_instance(data_path, options, &expected)
                }
                None => EngineStore::open(data_path, options),
            },
        )
        .await
    }

    async fn bind_with(
        address: SocketAddr,
        data: &Path,
        runtime: &Path,
        console_dir: Option<&Path>,
        gateway_dir: Option<&Path>,
        open: impl FnOnce() -> rowvane_core::Result<EngineStore> + Send + 'static,
    ) -> io::Result<Self> {
        let address = boundary::loopback(address)?;
        let gateway_dir = gateway_dir
            .map(|gateway| gateway_directory(gateway, data, runtime, console_dir))
            .transpose()?
            .map(Arc::new);
        let restored = workspace_restore_marker(data, gateway_dir.as_deref())?;
        let console = console_dir
            .map(|dir| ConsoleAssets::load(dir, data, runtime))
            .transpose()?;
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let session = session::start(runtime, data, address)?;
        let policy = Policy::new(address, session.bearer);
        let EngineTask {
            commands: engine,
            access: engine_access,
            startup,
            thread: owner,
        } = api::start(open, session.run_id.clone(), gateway_dir.clone(), restored)?;
        let app = Arc::new(App {
            session,
            gateway_directory: gateway_dir,
            policy,
            console,
            engine,
            engine_access,
            ids: AtomicU64::new(0),
            bodies: Arc::new(Semaphore::new(16 * BODY_LIMIT)),
            large_replies: Arc::new(Semaphore::new(4)),
            startup,
            streams: Arc::new(Semaphore::new(16)),
            exports: Arc::new(Semaphore::new(2)),
            doctor_reads: Arc::new(Semaphore::new(2)),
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
        let opening_error = std::pin::pin!(opening_failure(app.startup.clone()));
        let mut opening_error = opening_error;
        let mut lease_expiry = tokio::time::interval(Duration::from_secs(1));
        lease_expiry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut cleanup: Option<tokio::task::JoinHandle<()>> = None;
        let result = loop {
            tokio::select! {
                _ = &mut shutdown => break Ok(()),
                error = &mut opening_error => break Err(error),
                _ = lease_expiry.tick() => {
                    if cleanup.as_ref().is_none_or(tokio::task::JoinHandle::is_finished) {
                        let access = Arc::clone(&app.engine_access);
                        cleanup = Some(tokio::task::spawn_blocking(move || access.expire_snapshot_leases()));
                    }
                }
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
        if let Some(cleanup) = cleanup {
            let _ = cleanup.await;
        }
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

pub(crate) fn gateway_directory(
    gateway: &Path,
    data: &Path,
    runtime: &Path,
    console: Option<&Path>,
) -> io::Result<GatewayDirectory> {
    let gateway = GatewayDirectory::open(gateway)?;
    for protected in [Some(data), Some(runtime), console].into_iter().flatten() {
        let protected = protected.canonicalize()?;
        if contains_directory(&protected, &gateway.path)?
            || contains_directory(&gateway.path, &protected)?
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "gateway directory must be disjoint from engine data, runtime and console assets",
            ));
        }
    }
    gateway.verify()?;
    Ok(gateway)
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
        let asset = self
            .console
            .as_ref()
            .and_then(|console| console.find(&request));
        let access = if asset.is_some() {
            self.policy.check_origin(&request)
        } else {
            self.policy.allows(&request)
        };
        let dispatched = match (access, asset) {
            (Err(StatusCode::UNAUTHORIZED), _) => Err(Reply::error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "a valid session capability is required",
                false,
            )),
            (Err(status), _) => Err(Reply::error(
                status,
                "FORBIDDEN",
                "the request authority or origin was denied",
                false,
            )),
            (Ok(()), Some(_)) if !request.body().is_end_stream() => Err(Reply::error(
                StatusCode::BAD_REQUEST,
                "UNEXPECTED_BODY",
                "this route does not accept a body",
                false,
            )),
            (Ok(()), Some((media_type, bytes))) => {
                let mut reply = response(
                    id,
                    StatusCode::OK,
                    media_type,
                    Full::new(bytes.clone()).boxed_unsync(),
                );
                reply.headers_mut().insert(
                    header::CONTENT_SECURITY_POLICY,
                    header::HeaderValue::from_static(CONTENT_POLICY),
                );
                return reply;
            }
            (Ok(()), None) if !boundary::is_health(&request) && !compatible_version(&request) => {
                Err(Reply::error(
                    StatusCode::CONFLICT,
                    "INCOMPATIBLE_API",
                    "use a client that supports API major 1",
                    false,
                ))
            }
            (Ok(()), None)
                if request.method() == Method::GET
                    && request
                        .uri()
                        .path_and_query()
                        .is_some_and(|path| path.as_str() == live::ROUTE) =>
            {
                self.diagnose_live(&request)
                    .await
                    .map(|reply| (reply, None))
            }
            (Ok(()), None)
                if !boundary::is_health(&request)
                    && !matches!(&*self.startup.borrow(), Startup::Open(_)) =>
            {
                Err(unavailable())
            }
            (Ok(()), None)
                if request.method() == Method::POST
                    && request.uri().path().starts_with("/api/v1/tables/")
                    && request.uri().path().ends_with("/export-rows") =>
            {
                match self.export_table_rows(request, id).await {
                    Ok(response) => return response,
                    Err(error) => Err(error),
                }
            }
            (Ok(()), None)
                if request.method() == Method::GET && request.uri().path() == "/api/v1/events" =>
            {
                match self.subscribe(&request, id) {
                    Ok(response) => return response,
                    Err(error) => Err(error),
                }
            }
            (Ok(()), None)
                if request.method() == Method::GET
                    && request
                        .uri()
                        .path()
                        .starts_with("/api/v1/snapshot-handles/")
                    && request.uri().path().ends_with("/export") =>
            {
                match self.export_snapshot(request, id).await {
                    Ok(response) => return response,
                    Err(error) => Err(error),
                }
            }
            (Ok(()), None) => self.dispatch(request, id).await,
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

    async fn export_table_rows(
        &self,
        request: Request<Incoming>,
        id: u64,
    ) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Reply> {
        if request.uri().query().is_some() {
            return Err(not_found());
        }
        let path = request
            .uri()
            .path()
            .strip_prefix("/api/v1/tables/")
            .and_then(|path| path.strip_suffix("/export-rows"))
            .ok_or_else(not_found)?;
        let table = Id::new(path).map_err(|_| not_found())?;
        let headers = request.headers();
        let mut confirmations = headers.get_all("x-rowvane-plaintext-export").iter();
        let confirmed = confirmations
            .next()
            .is_some_and(|header| header.as_bytes() == b"yes")
            && confirmations.next().is_none();
        let (body, _budget) = self
            .collect(request, api::table_inspection::EXPORT_REQUEST_BYTES)
            .await?;
        let stream_request: api::table_inspection::ExportRequest =
            api::decode(&body).map_err(api::engine_error)?;
        let slot = Arc::new(
            Arc::clone(&self.exports)
                .try_acquire_owned()
                .map_err(|_| overloaded())?,
        );
        let worker_slot = Arc::clone(&slot);
        let access = Arc::clone(&self.engine_access);
        let runtime = tokio::runtime::Handle::current();
        let deadline = tokio::time::Instant::now() + REQUEST_TIME;
        let (send, receive) = mpsc::channel(1);
        let (started, ready) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let _slot = worker_slot;
            let prepared = access
                .pin_table_rows(&table, &stream_request, confirmed)
                .and_then(|stream| Ok((stream.start()?, stream)));
            let (header, stream) = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    let _ = started.send(Err(error));
                    return;
                }
            };
            if started.send(Ok(())).is_err() {
                return;
            }
            let emit = |chunk| {
                matches!(
                    runtime.block_on(async {
                        tokio::time::timeout_at(deadline, send.send(Bytes::from(chunk))).await
                    }),
                    Ok(Ok(()))
                )
            };
            if let Err(error) = stream.send(header, emit) {
                let mut line =
                    serde_json::to_vec(&serde_json::json!({"kind":"incomplete","code":error.code}))
                        .expect("serializable table stream error");
                line.push(b'\n');
                emit(line);
            }
        });
        ready
            .await
            .map_err(|_| unavailable())?
            .map_err(api::engine_error)?;
        Ok(response(
            id,
            StatusCode::OK,
            "application/x-ndjson",
            ChunkBody::new(receive, slot).boxed_unsync(),
        ))
    }

    async fn export_snapshot(
        &self,
        request: Request<Incoming>,
        id: u64,
    ) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Reply> {
        if request.uri().query().is_some() {
            return Err(not_found());
        }
        if !request.body().is_end_stream() {
            return Err(Reply::error(
                StatusCode::BAD_REQUEST,
                "UNEXPECTED_BODY",
                "this route does not accept a body",
                false,
            ));
        }
        let path = request
            .uri()
            .path()
            .strip_prefix("/api/v1/snapshot-handles/")
            .and_then(|path| path.strip_suffix("/export"))
            .ok_or_else(not_found)?;
        let handle = Id::new(path).map_err(|_| not_found())?;
        let confirmed = request
            .headers()
            .get("x-rowvane-plaintext-export")
            .is_some_and(|header| header.as_bytes() == b"yes");
        let slot = Arc::new(
            Arc::clone(&self.exports)
                .try_acquire_owned()
                .map_err(|_| overloaded())?,
        );
        let job_slot = Arc::clone(&slot);
        let access = Arc::clone(&self.engine_access);
        let (send, receive) = mpsc::channel(1);
        let (started, ready) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let _slot = job_slot;
            let (mut export, header) = match access.start_export(&handle, confirmed) {
                Ok(export) => export,
                Err(error) => {
                    let _ = started.send(Err(error));
                    return;
                }
            };
            if started.send(Ok(())).is_err() || send.blocking_send(Bytes::from(header)).is_err() {
                return;
            }
            let terminal = loop {
                if send.is_closed() {
                    return;
                }
                match access.export_chunk(&mut export) {
                    Ok(chunk) if chunk.is_empty() => {
                        break export.finish().map(|footer| {
                            serde_json::to_vec(&footer).expect("serializable completion")
                        });
                    }
                    Ok(chunk) => {
                        if send.blocking_send(Bytes::from(chunk)).is_err() {
                            return;
                        }
                    }
                    Err(error) => break Err(error),
                }
            };
            let mut terminal = terminal.unwrap_or_else(|error| {
                serde_json::to_vec(&serde_json::json!({"kind":"incomplete","code":error.code}))
                    .expect("serializable export error")
            });
            terminal.push(b'\n');
            let _ = send.blocking_send(Bytes::from(terminal));
        });
        ready
            .await
            .map_err(|_| unavailable())?
            .map_err(api::engine_error)?;
        Ok(response(
            id,
            StatusCode::OK,
            "application/x-ndjson",
            ChunkBody::new(receive, slot).boxed_unsync(),
        ))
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
        let startup = self.startup.borrow();
        let Startup::Open(events) = &*startup else {
            return Err(unavailable());
        };
        let body = events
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
        if route.unanswered().is_some() {
            let epoch = self.engine_access.write_epoch().ok_or_else(unavailable)?;
            let mut supplied = request.headers().get_all("x-rowvane-write-epoch").iter();
            if supplied.next().map(|value| value.as_bytes())
                != epoch.as_ref().map(|epoch| epoch.as_str().as_bytes())
                || supplied.next().is_some()
            {
                return Err(Reply::error(
                    StatusCode::CONFLICT,
                    "WRITE_EPOCH_REQUIRED",
                    "reconnect to the current write authority before submitting a new request",
                    false,
                ));
            }
        }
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
            let limit = match route {
                Route::CheckSourceProgress | Route::CheckSourceProgressDetails => {
                    crate::source_handoff::MAX_INPUT_BYTES
                }
                Route::CheckSourceEnrollment => crate::api::source_enrollment::MAX_INPUT_BYTES,
                Route::SourceKeyCapacityProjection(_) => {
                    crate::api::source_key::MAX_KEY_REQUEST_BYTES
                }
                Route::CheckWriteProof => crate::write_proof::MAX_PROOF_BYTES,
                Route::OpenReportSnapshots => crate::snapshot_export::MAX_REPORT_PAIR_REQUEST_BYTES,
                _ => BODY_LIMIT,
            };
            self.collect(request, limit).await?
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
            writer_enqueued: None,
            lifecycle: route.catalog_request(&body)?,
            route,
            id,
            body,
            body_budget,
            reply_budget,
            reply,
        };
        send_command(&self.engine, self.engine_access.clone(), envelope, response).await
    }

    async fn diagnose_live(&self, request: &Request<Incoming>) -> Result<Reply, Reply> {
        if !request.body().is_end_stream() {
            return Err(Reply::error(
                StatusCode::BAD_REQUEST,
                "UNEXPECTED_BODY",
                "this route does not accept a body",
                false,
            ));
        }
        let budget = Arc::clone(&self.doctor_reads)
            .try_acquire_owned()
            .map_err(|_| overloaded())?;
        let lifecycle = match &*self.startup.borrow() {
            Startup::Recovering => Lifecycle::Recovering,
            Startup::Open(_) => Lifecycle::Ready,
            Startup::Failed(_) => Lifecycle::Faulted,
        };
        let access = Arc::clone(&self.engine_access);
        let runtime = Arc::clone(&self.session.directory);
        let run_id = self.session.run_id.clone();
        let gateway = self.gateway_directory.clone();
        let report = tokio::task::spawn_blocking(move || {
            let _budget = budget;
            let sample = (lifecycle == Lifecycle::Ready)
                .then(|| access.doctor_sample())
                .flatten();
            live::from_server(
                &run_id,
                lifecycle,
                sample,
                access.live_directory(),
                &runtime,
                gateway.as_deref(),
            )
        })
        .await
        .map_err(|_| unavailable())?
        .map_err(api::engine_error)?;
        let document = serde_json::to_value(report).map_err(|_| unavailable())?;
        Ok(Reply::ok(document))
    }

    async fn collect(
        &self,
        request: Request<Incoming>,
        limit: usize,
    ) -> Result<(Bytes, Option<OwnedSemaphorePermit>), Reply> {
        let hint = request.body().size_hint();
        if hint.lower() > limit as u64 {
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
        let capacity = hint.upper().unwrap_or(limit as u64).min(limit as u64) as u32;
        let mut permit = Arc::clone(&self.bodies)
            .try_acquire_many_owned(capacity)
            .map_err(|_| overloaded())?;
        let collection = timeout(BODY_TIME, assemble(request.into_body(), capacity as usize)).await;
        let bytes = match collection {
            Err(_) => {
                return Err(Reply::error(
                    StatusCode::REQUEST_TIMEOUT,
                    "BODY_TIMEOUT",
                    "request body timed out",
                    true,
                ));
            }
            Ok(result) => result?,
        };
        let budget = permit.split(bytes.capacity());
        Ok((Bytes::from(bytes), budget))
    }
}

async fn assemble<B>(mut body: B, limit: usize) -> Result<Vec<u8>, Reply>
where
    B: Body<Data = Bytes> + Unpin,
{
    let mut bytes = Vec::<u8>::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| invalid_body())?;
        if let Ok(data) = frame.into_data() {
            let needed = bytes
                .len()
                .checked_add(data.len())
                .filter(|n| *n <= limit)
                .ok_or_else(body_limit)?;
            if needed > bytes.capacity() {
                let capacity = bytes.capacity().saturating_mul(2).max(needed).min(limit);
                bytes
                    .try_reserve_exact(capacity - bytes.len())
                    .map_err(|_| overloaded())?;
            }
            bytes.extend_from_slice(&data);
        }
    }
    Ok(bytes)
}

fn invalid_body() -> Reply {
    Reply::error(
        StatusCode::BAD_REQUEST,
        "INVALID_BODY",
        "request body could not be read",
        false,
    )
}

async fn opening_failure(mut startup: watch::Receiver<Startup>) -> io::Error {
    let failure = match startup
        .wait_for(|s| !matches!(s, Startup::Recovering))
        .await
    {
        Ok(state) => match &*state {
            Startup::Failed(error) => Some(io::Error::other(error.clone())),
            _ => None,
        },
        Err(_) => Some(io::Error::other(
            "engine startup ended before recovery completed",
        )),
    };
    match failure {
        Some(error) => error,
        None => std::future::pending().await,
    }
}

async fn send_command(
    engine: &mpsc::Sender<Envelope>,
    access: Arc<EngineAccess>,
    envelope: Envelope,
    response: oneshot::Receiver<(Reply, Option<OwnedSemaphorePermit>)>,
) -> Result<(Reply, Option<OwnedSemaphorePermit>), Reply> {
    let unanswered = envelope.route.unanswered().unwrap_or(unavailable);
    match access.admit(engine, envelope) {
        Ok(None) => response.await.map_err(|_| unanswered()),
        Ok(Some(read)) => tokio::task::spawn_blocking(move || access.read(read))
            .await
            .map_err(|_| unavailable()),
        Err(AdmissionError::Building) => Err(api::view_building()),
        Err(AdmissionError::Full) => Err(overloaded()),
        Err(AdmissionError::Closed) => Err(unavailable()),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_parked_doctor_observation_does_not_delay_runtime_reuse_after_shutdown() {
        use std::{fs, os::unix::fs::DirBuilderExt};

        let root = std::env::temp_dir().join(session::random_id().unwrap());
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let data = root.join("data");
        let runtime = root.join("runtime");
        fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
        let instance = Id::new("c7f40ed1-cfcf-43b3-9bbc-7b2e9bbc537e").unwrap();
        drop(EngineStore::initialize(&data, instance, StoreOptions::default()).unwrap());
        let bind = "127.0.0.1:0".parse().unwrap();
        let server = Server::bind(bind, &data, &runtime).await.unwrap();
        let observation = Arc::clone(&server.app.session.directory);
        let (entered, working) = oneshot::channel();
        let (resume, parked) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            parked.recv_timeout(Duration::from_secs(5)).unwrap();
            observation.verify().unwrap();
        });
        let (stop, shutdown) = oneshot::channel();
        let run = tokio::spawn(server.run(async {
            let _ = shutdown.await;
        }));
        working.await.unwrap();
        stop.send(()).unwrap();
        run.await.unwrap().unwrap();
        let reopened = Server::bind(bind, &data, &runtime).await;
        resume.send(()).unwrap();
        worker.await.unwrap();
        if let Ok(server) = reopened {
            server.run(async {}).await.unwrap();
            fs::remove_dir_all(root).unwrap();
        } else {
            fs::remove_dir_all(root).unwrap();
            panic!("the parked doctor retained a runtime lock after shutdown");
        }
    }

    #[tokio::test]
    async fn gateway_refuses_an_ancestor_replaced_after_directory_validation() {
        use std::{
            fs,
            os::unix::fs::{DirBuilderExt, symlink},
        };
        struct Root(std::path::PathBuf);
        impl Drop for Root {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let root = Root(std::env::temp_dir().join(session::random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        for name in [
            "runtime",
            "runtime/delivery",
            "selected",
            "selected/delivery",
        ] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(root.0.join(name))
                .unwrap();
        }
        let data = root.0.join("data");
        let runtime = root.0.join("runtime");
        let selected = root.0.join("selected");
        let gateway = selected.join("delivery");
        let other = root.0.join("moved");
        let instance = Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4f7").unwrap();
        drop(EngineStore::initialize(&data, instance, StoreOptions::default()).unwrap());
        let (open_data, redirect) = (data.clone(), runtime.clone());
        let server = Server::bind_with(
            "127.0.0.1:0".parse().unwrap(),
            &data,
            &runtime,
            None,
            Some(&gateway),
            move || {
                fs::rename(&selected, &other).unwrap();
                symlink(redirect, selected).unwrap();
                EngineStore::open(open_data, StoreOptions::default())
            },
        )
        .await
        .unwrap();
        let result = timeout(Duration::from_secs(5), server.run(std::future::pending()))
            .await
            .unwrap();
        assert!(result.is_err());
        assert_eq!(fs::read_dir(runtime.join("delivery")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_preparing_replacement_refuses_writes_and_serves_the_old_complete_cut() {
        use rowvane_core::{
            DataType, Identifier,
            durable::{Id, StoredColumn, TableDefinition},
            storage::{CommitOutcome, CommitPoint},
        };
        use serde_json::{Value, json};
        use std::{fs, os::unix::fs::DirBuilderExt, sync::mpsc as blocking};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct Root(std::path::PathBuf);
        impl Drop for Root {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let root = Root(std::env::temp_dir().join(session::random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let data = root.0.join("data");
        let runtime = root.0.join("runtime");
        fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
        let identify = |s| Id::new(s).unwrap();
        let name = |s| Identifier::new(s, false).unwrap();
        let view = "22345678-1234-4234-8234-123456789ab3";
        let key = identify("22345678-1234-4234-8234-123456789ab1");
        let mut store = EngineStore::initialize(
            &data,
            identify("22345678-1234-4234-8234-123456789ab0"),
            StoreOptions::default(),
        )
        .unwrap();
        assert!(matches!(
            store.create_table(
                identify("22345678-1234-4234-8234-123456789ab2"),
                TableDefinition {
                    name: name("items"),
                    primary_key_column_id: key.clone(),
                    columns: vec![StoredColumn {
                        column_id: key,
                        name: name("id"),
                        data_type: DataType::Int64,
                        nullable: false
                    }],
                }
            ),
            CommitOutcome::Committed(_)
        ));
        assert!(matches!(
            store.register_view(
                identify(view),
                name("chosen"),
                "SELECT COUNT(*) AS total FROM items".into()
            ),
            CommitOutcome::Committed(_)
        ));
        drop(store);

        let (entered, building) = oneshot::channel();
        let (release, wait) = blocking::channel();
        let open = data.clone();
        let server = Server::bind_with(
            "127.0.0.1:0".parse().unwrap(),
            &data,
            &runtime,
            None,
            None,
            move || {
                let mut store = EngineStore::open(open, StoreOptions::default())?;
                let mut entered = Some(entered);
                store.set_observer(move |point, _| {
                    if point == CommitPoint::Prepared
                        && let Some(entered) = entered.take()
                    {
                        entered.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    }
                });
                Ok(store)
            },
        )
        .await
        .unwrap();
        let address = server.local_addr();
        let session: Value =
            serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
        let bearer = session["bearer_token"].as_str().unwrap();
        let (stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(server.run(async move {
            let _ = shutdown.await;
        }));
        let exchange = |path: &str, body: Option<Value>| {
            let request = if let Some(body) = body {
                let body = body.to_string();
                format!(
                    "POST /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {bearer}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
            } else {
                format!(
                    "GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {bearer}\r\n\r\n"
                )
            };
            async move {
                let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
                stream.write_all(request.as_bytes()).await.unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).await.unwrap();
                let (headers, body) = response.split_once("\r\n\r\n").unwrap();
                (
                    headers
                        .split_whitespace()
                        .nth(1)
                        .unwrap()
                        .parse::<u16>()
                        .unwrap(),
                    serde_json::from_str::<Value>(body).unwrap(),
                )
            }
        };
        timeout(Duration::from_secs(2), async {
            while exchange("ready", None).await.0 != 200 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let building_request = tokio::spawn(exchange(
            "catalog/view-replacements",
            Some(json!({
                "view_id": view, "operation_id": "22345678-1234-4234-8234-123456789ab4",
                "expected_generation": "1", "sql": "SELECT id FROM items", "expected_commit": "2",
            })),
        ));
        timeout(Duration::from_secs(2), building)
            .await
            .unwrap()
            .unwrap();
        let (status, old) = timeout(
            Duration::from_secs(1),
            exchange(&format!("views/{view}/snapshot"), None),
        )
        .await
        .expect("read bypasses paused writer");
        assert_eq!(status, 200);
        assert_eq!(old["published_commit"], "2");
        assert_eq!(old["generation"], "1");
        assert_eq!(old["columns"][0]["name"], "total");
        assert_eq!(old["rows"][0]["values"][0]["value"], "0");
        let (_, status) = timeout(Duration::from_secs(1), exchange("status", None))
            .await
            .unwrap();
        assert_eq!(status["view_build"]["phase"], "building");
        assert_eq!(status["view_build"]["view_id"], view);
        let (status, conflict) = timeout(
            Duration::from_secs(1),
            exchange("transactions", Some(json!({}))),
        )
        .await
        .unwrap();
        assert_eq!(status, 503);
        assert_eq!(conflict["error"]["code"], "VIEW_BUILDING");
        assert_eq!(conflict["error"]["retryable"], true);
        release.send(()).unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), building_request)
                .await
                .unwrap()
                .unwrap()
                .0,
            200
        );
        let (_, next) = exchange(&format!("views/{view}/snapshot"), None).await;
        assert_eq!(next["published_commit"], "3");
        assert_eq!(next["generation"], "2");
        assert_eq!(next["columns"][0]["name"], "id");
        assert_eq!(next["rows"], json!([]));
        let (_, status) = exchange("status", None).await;
        assert_eq!(status["view_build"], Value::Null);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn unanswered_admitted_write_is_unknown_but_refused_send_is_definitive() {
        let (send, mut commands) = mpsc::channel(1);
        let (reply, response) = oneshot::channel();
        let envelope = Envelope {
            writer_enqueued: None,
            lifecycle: None,
            route: Route::Submit,
            id: 1,
            body: Bytes::new(),
            body_budget: None,
            reply_budget: None,
            reply,
        };
        let (result, ()) = tokio::join!(
            send_command(&send, Arc::new(EngineAccess::default()), envelope, response),
            async {
                drop(commands.recv().await.unwrap());
            }
        );
        let Err(error) = result else {
            panic!("lost reply")
        };
        let body = serde_json::from_slice::<serde_json::Value>(&error.into_parts(1).1).unwrap();
        assert_eq!(body["error"]["code"], "OUTCOME_UNKNOWN");
        drop(commands);
        let (reply, response) = oneshot::channel();
        let envelope = Envelope {
            writer_enqueued: None,
            lifecycle: None,
            route: Route::Submit,
            id: 2,
            body: Bytes::new(),
            body_budget: None,
            reply_budget: None,
            reply,
        };
        let Err(error) =
            send_command(&send, Arc::new(EngineAccess::default()), envelope, response).await
        else {
            panic!("closed channel")
        };
        let body = serde_json::from_slice::<serde_json::Value>(&error.into_parts(2).1).unwrap();
        assert_eq!(body["error"]["code"], "NOT_READY");
    }

    #[tokio::test]
    async fn opening_engine_does_not_block_health_and_ready_is_explicitly_retryable() {
        use std::{fs, os::unix::fs::DirBuilderExt};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Root(std::path::PathBuf);
        impl Drop for Root {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let root = Root(std::env::temp_dir().join(session::random_id().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        let data = root.0.join("data");
        let runtime = root.0.join("runtime");
        fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
        let id = rowvane_core::durable::Id::new("24460d1e-a893-4c7d-ad9d-f8ef93bf9a74").unwrap();
        drop(EngineStore::initialize(&data, id, StoreOptions::default()).unwrap());
        let (release, pause) = std::sync::mpsc::channel();
        let path = data.clone();
        let server = Server::bind_with(
            "127.0.0.1:0".parse().unwrap(),
            &data,
            &runtime,
            None,
            None,
            move || {
                pause.recv_timeout(Duration::from_secs(2)).map_err(|_| {
                    rowvane_core::Error::new(
                        "TEST_WAIT",
                        "listener did not become available during opening",
                    )
                })?;
                EngineStore::open(path, StoreOptions::default())
            },
        )
        .await
        .unwrap();
        let address = server.local_addr();
        let capability: serde_json::Value =
            serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
        let auth = format!(
            "Authorization: Bearer {}\r\n",
            capability["bearer_token"].as_str().unwrap()
        );
        let (stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(server.run(async move {
            let _ = shutdown.await;
        }));
        let exchange = |path: &'static str, auth: String| async move {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    format!("GET {path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n").as_bytes(),
                )
                .await
                .unwrap();
            let mut text = String::new();
            stream.read_to_string(&mut text).await.unwrap();
            text
        };
        let health = timeout(
            Duration::from_secs(1),
            exchange("/api/v1/health", String::new()),
        )
        .await
        .unwrap();
        assert!(health.starts_with("HTTP/1.1 200 "), "{health}");
        let ready = timeout(
            Duration::from_secs(1),
            exchange("/api/v1/ready", auth.clone()),
        )
        .await
        .unwrap();
        assert!(ready.starts_with("HTTP/1.1 503 "), "{ready}");
        let (_, json) = ready.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(json).unwrap()["error"]["retryable"],
            true
        );
        let unauthorized = timeout(Duration::from_secs(1), exchange(live::ROUTE, String::new()))
            .await
            .unwrap();
        assert!(unauthorized.starts_with("HTTP/1.1 401 "));
        let recovering = timeout(Duration::from_secs(1), exchange(live::ROUTE, auth.clone()))
            .await
            .unwrap();
        assert!(recovering.starts_with("HTTP/1.1 200 "));
        let (_, body) = recovering.split_once("\r\n\r\n").unwrap();
        let recovering: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(recovering["run_id"], capability["run_id"]);
        assert_eq!(recovering["lifecycle"], "recovering");
        assert_eq!(recovering["readable"], false);
        assert_eq!(recovering["write_ready"], false);
        assert!(recovering.get("workspace").is_none());
        assert_eq!(recovering["checks"]["disk"]["code"], "NOT_CHECKED");
        release.send(()).unwrap();
        timeout(Duration::from_secs(2), async {
            loop {
                if exchange("/api/v1/ready", auth.clone())
                    .await
                    .starts_with("HTTP/1.1 200 ")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }
    #[tokio::test]
    async fn chunked_progress_requirements_respect_the_read_route_limit() {
        use std::{
            collections::VecDeque,
            pin::Pin,
            task::{Context, Poll},
        };
        struct Chunks(VecDeque<Bytes>);
        impl Body for Chunks {
            type Data = Bytes;
            type Error = Infallible;

            fn poll_frame(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
                Poll::Ready(
                    self.0
                        .pop_front()
                        .map(|bytes| Ok(hyper::body::Frame::data(bytes))),
                )
            }
        }
        let half = crate::source_handoff::MAX_INPUT_BYTES / 2;
        let chunks = Chunks(
            [
                Bytes::from(vec![b'x'; half]),
                Bytes::from(vec![b'y'; half + 1]),
            ]
            .into(),
        );
        let limit = crate::source_handoff::MAX_INPUT_BYTES;
        let refused = assemble(chunks, limit)
            .await
            .expect_err("body exceeded the byte limit");
        assert_eq!(refused.into_parts(1).0, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn fragmented_body_releases_each_frame_before_polling_next() {
        use std::pin::Pin;
        use std::sync::atomic::AtomicUsize;
        use std::task::{Context, Poll};
        struct Byte(Arc<AtomicUsize>);
        impl AsRef<[u8]> for Byte {
            fn as_ref(&self) -> &[u8] {
                b"x"
            }
        }
        impl Drop for Byte {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        struct Frames {
            left: usize,
            live: Arc<AtomicUsize>,
            peak: usize,
        }
        impl Body for Frames {
            type Data = Bytes;
            type Error = Infallible;
            fn poll_frame(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
                if self.left == 0 {
                    return Poll::Ready(None);
                }
                self.left -= 1;
                let live = self.live.fetch_add(1, Ordering::Relaxed) + 1;
                self.peak = self.peak.max(live);
                Poll::Ready(Some(Ok(hyper::body::Frame::data(Bytes::from_owner(Byte(
                    Arc::clone(&self.live),
                ))))))
            }
        }
        let live = Arc::new(AtomicUsize::new(0));
        let mut body = Frames {
            left: 128,
            live: Arc::clone(&live),
            peak: 0,
        };
        let Ok(bytes) = assemble(&mut body, 128).await else {
            panic!("valid body")
        };
        assert_eq!(bytes, b"x".repeat(128));
        assert_eq!(body.peak, 1);
        assert_eq!(live.load(Ordering::Relaxed), 0);
        assert!(
            assemble(Full::new(Bytes::from_static(b"oversize")), 7)
                .await
                .is_err()
        );
    }
}
