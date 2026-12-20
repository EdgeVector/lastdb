//! Owner-socket and app-socket request framing, body-budget admission, and worker dispatch.

use std::os::unix::net::UnixStream;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use fold_db::access::AccessContext;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::Instrument;

use lastdb_api::route::{AppBindRoute, AppsBindRoute, HealthRoute, WriteRoute};
use lastdb_api::{Error, ErrorCode};

use super::app_bindings::{AppBinding, AppBindings};
use super::reply::error_reply;
use super::uds_conn::{log_io, retain_permits, set_send_buffer};
use super::{block_on_route, calling_app, route_body};
use crate::host::{ops, Host};
use crate::lastdb_uds::uds_http::{self, UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::{self, Matched, Routed};
use crate::lastdb_uds::{ConnectionWork, SubmitError, UdsSocket, UdsWorkerPool};

/// The app socket does not share the owner's workers. An app that opens
/// connections and sends nothing can fill only this many workers, so it
/// cannot starve the owner socket.
const APP_SOCKET_WORKERS: usize = 4;
/// Queued connections in front of [`APP_SOCKET_WORKERS`]. As deep as the owner
/// socket's default (`LASTDB_UDS_QUEUE`, 256). A queued connection costs one
/// file descriptor. Refusing at eight broke ordinary parallel reads.
const APP_SOCKET_QUEUE: usize = 256;
/// No file bytes cross the app API, so a larger body is refused.
const APP_MAX_BODY_LEN: usize = lastdb_api::limits::APP_MAX_BODY_BYTES;
const APP_BODY_TOO_LARGE: &str = "request body is larger than 8 MiB";
const BINDINGS_UNAVAILABLE: &str = "app database bindings are unavailable";

const fn parse_budget(max_body: usize) -> usize {
    max_body + 4 * uds_http::MAX_HEADERS_TOTAL + 4 * uds_http::MAX_LINE_LEN
}

#[derive(Clone)]
pub struct UdsServer {
    host: Arc<Host>,
    handle: tokio::runtime::Handle,
    pool: UdsWorkerPool,
    body_budget: Arc<Semaphore>,
    mutation_replies: Arc<Semaphore>,
    parse_permits: u32,
    read_policy: uds_http::ReadPolicy,
    /// True for the server of the app socket.
    apps: bool,
    binding: Option<Arc<AppBinding>>,
    app_bindings: Option<Arc<AppBindings>>,
    shared_app_bindings: Arc<OnceLock<Weak<AppBindings>>>,
}

impl UdsServer {
    #[must_use]
    pub fn new(host: Arc<Host>, handle: tokio::runtime::Handle, pool: UdsWorkerPool) -> Self {
        Self::with_limits(host, handle, pool, uds_http::MAX_BODY_LEN, false)
    }

    /// The app-socket server. It shares the host and the runtime handle only.
    /// Its workers and its body budget are its own, so load on `apps.sock`
    /// can delay only other requests on `apps.sock`.
    #[must_use]
    pub fn for_apps(&self) -> Self {
        let pool = UdsWorkerPool::fixed(APP_SOCKET_WORKERS, APP_SOCKET_QUEUE);
        let mut app_server = Self::with_limits(
            Arc::clone(&self.host),
            self.handle.clone(),
            pool,
            APP_MAX_BODY_LEN,
            true,
        );
        app_server.shared_app_bindings = Arc::clone(&self.shared_app_bindings);
        app_server
    }

    #[must_use]
    pub fn with_app_bindings(mut self, app_server: &Self, stop: Arc<AtomicBool>) -> Self {
        let bindings = Arc::new(AppBindings::new(app_server.clone(), stop));
        let _ = self.shared_app_bindings.set(Arc::downgrade(&bindings));
        self.app_bindings = Some(bindings);
        self
    }

    pub fn stop_app_bindings(&self) {
        if let Some(bindings) = &self.app_bindings {
            bindings.stop();
        }
    }

    pub(super) fn bound_to(mut self, binding: Arc<AppBinding>) -> Self {
        self.binding = Some(binding);
        self
    }

    #[must_use]
    pub fn worker_pool(&self) -> UdsWorkerPool {
        self.pool.clone()
    }

    fn with_limits(
        host: Arc<Host>,
        handle: tokio::runtime::Handle,
        pool: UdsWorkerPool,
        max_body: usize,
        apps: bool,
    ) -> Self {
        let snapshot = pool.snapshot();
        let budget = parse_budget(max_body);
        let permits = snapshot
            .workers
            .saturating_mul(budget)
            .min(Semaphore::MAX_PERMITS);
        let read_policy = if apps {
            uds_http::ReadPolicy::app(max_body)
        } else {
            uds_http::ReadPolicy::owner(max_body)
        };
        Self {
            host,
            handle,
            pool,
            body_budget: Arc::new(Semaphore::new(permits)),
            mutation_replies: Arc::new(Semaphore::new(snapshot.workers)),
            parse_permits: budget as u32,
            read_policy,
            apps,
            binding: None,
            app_bindings: None,
            shared_app_bindings: Arc::new(OnceLock::new()),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn serve(&self, socket: &UdsSocket, stop: &AtomicBool) -> Result<(), String> {
        // SAFETY: `getuid()` has no preconditions.
        let uid = unsafe { libc::getuid() };
        socket
            .serve(uid, stop, |stream| {
                let server = self.clone();
                match self
                    .pool
                    .try_submit_owned_connection(stream, move |st, work| {
                        log_io(&server.serve_conn(st, work));
                    }) {
                    Ok(()) => {}
                    Err(SubmitError::QueueFull) => {
                        let p = self.pool.snapshot();
                        tracing::warn!(
                            workers = p.workers,
                            queue_capacity = p.queue_capacity,
                            in_flight = p.in_flight,
                            rejects = p.queue_full_rejects,
                            "uds worker queue full"
                        );
                    }
                    Err(SubmitError::ShutDown) => tracing::error!("uds worker pool shut down"),
                }
            })
            .map_err(|e| format!("owner accept loop failed: {e}"))
    }

    fn serve_conn(&self, stream: UnixStream, comp: ConnectionWork) -> std::io::Result<()> {
        set_send_buffer(&stream);
        if let Ok(lease) = Arc::clone(&self.body_budget).try_acquire_many_owned(self.parse_permits)
        {
            return self.serve_reserved(stream, comp, lease);
        }
        let server = self.clone();
        self.handle.spawn(
            async move {
                match Arc::clone(&server.body_budget)
                    .acquire_many_owned(server.parse_permits)
                    .await
                {
                    Ok(lease) => comp.resume(stream, move |s, c| {
                        log_io(&server.serve_reserved(s, c, lease));
                    }),
                    Err(e) => tracing::debug!(error = %e, "socket connection ended with error"),
                }
            }
            .in_current_span(),
        );
        Ok(())
    }

    fn serve_reserved(
        &self,
        mut stream: UnixStream,
        comp: ConnectionWork,
        mut lease: OwnedSemaphorePermit,
    ) -> std::io::Result<()> {
        let started = Instant::now();
        let (req, ctx) = match uds_http::receive_connection(
            &mut stream,
            &self.host.user_hash,
            &self.read_policy,
        )? {
            uds_http::Received::Finished => return Ok(()),
            uds_http::Received::BodyTooLarge(req) => {
                let response = error_reply(Error::new(ErrorCode::TooLarge, APP_BODY_TOO_LARGE));
                let call = ops::call_of(&req.target);
                return self.finish(&mut stream, &req, call, response, started);
            }
            uds_http::Received::Ready(req, ctx) => (req, ctx),
        };
        let call = ops::call_of(&req.target);
        if self.apps {
            let shared = self.shared_app_bindings.get().and_then(Weak::upgrade);
            let response = calling_app::serve(
                &self.handle,
                &req,
                &ctx,
                &self.host,
                self.binding.as_deref(),
                shared.as_deref(),
            );
            return self.finish(&mut stream, &req, call, response, started);
        }
        let matched = match uds_router::route(&req) {
            Routed::Route(matched) => matched,
            Routed::MethodNotAllowed { allow } => {
                let response = uds_router::method_not_allowed_response(&allow);
                return self.finish(&mut stream, &req, call, response, started);
            }
            Routed::NotFound => {
                let response = uds_router::not_found_response();
                return self.finish(&mut stream, &req, call, response, started);
            }
        };
        if let Some(refusal) = route_body::query_refusal(matched.info, &req) {
            let response = error_reply(refusal);
            return self.finish(&mut stream, &req, call, response, started);
        }
        // A write leaves the socket worker while it waits.
        let deferred = matched.is::<WriteRoute>();
        if deferred && retain_permits(&mut lease, &req) {
            self.spawn_deferred(Deferred {
                stream,
                comp,
                lease,
                req,
                ctx,
                call,
                matched,
                started,
            });
            return Ok(());
        }
        let resp = if let Some(refusal) = health_body_refusal(&matched, &req) {
            error_reply(refusal)
        } else if matched.is::<HealthRoute>() {
            // The node answers while a database is not open: `/api/v2/status` names it.
            // The health of the node is the health of the database a request reaches when
            // it names none. `databases.all` of the status has `requires_recovery` of each.
            uds_router::health_response(
                self.host
                    .default_store()
                    .is_ok_and(|store| store.db_ops().native_runtime().requires_recovery()),
            )
        } else if matched.is::<AppsBindRoute>() {
            match (&self.app_bindings, route_body::json::<AppsBindRoute>(&req)) {
                (Some(bindings), Ok(request)) => super::reply::reply::<AppsBindRoute>(
                    bindings.bind_route(request, &req, &ctx, &self.host),
                ),
                (None, _) => error_reply(Error::new(ErrorCode::Busy, BINDINGS_UNAVAILABLE)),
                (_, Err(error)) => error_reply(error),
            }
        } else if matched.is::<AppBindRoute>() {
            match (&self.app_bindings, route_body::json::<AppBindRoute>(&req)) {
                (Some(bindings), Ok(request)) => super::reply::reply::<AppBindRoute>(
                    bindings.app_bind_route(request, &req, &self.host, None),
                ),
                (None, _) => error_reply(Error::new(ErrorCode::Busy, BINDINGS_UNAVAILABLE)),
                (_, Err(error)) => error_reply(error),
            }
        } else {
            block_on_route(&self.handle, &matched, &req, &ctx, &self.host)
        };
        self.finish(&mut stream, &req, call, resp, started)
    }

    fn finish(
        &self,
        stream: &mut UnixStream,
        req: &UdsRequest,
        call: ops::CallLabel,
        mut response: UdsResponse,
        started: Instant,
    ) -> std::io::Result<()> {
        if !self.apps {
            self.host
                .cloud_sync
                .append_payment_headers(&mut response.headers);
        }
        let wrote = uds_http::finish_connection(stream, &response);
        self.host.ops.record(&ops::Completed {
            apps: self.apps,
            headers: &req.headers,
            body: &req.body,
            call,
            status: response.status,
            elapsed: started.elapsed(),
        });
        wrote
    }

    fn spawn_deferred(&self, job: Deferred) {
        let (host, replies) = (Arc::clone(&self.host), Arc::clone(&self.mutation_replies));
        self.handle.spawn(
            async move {
                let timer = diagnostic_start(&job.req);
                let Ok(slot) = replies.acquire_owned().await else {
                    return;
                };
                let admission = timer.map(|(id, start)| (id, start, start.elapsed()));
                let Deferred {
                    stream,
                    comp,
                    lease,
                    req,
                    ctx,
                    call,
                    matched,
                    started,
                } = job;
                let mut resp = super::execute_route(&matched, &req, &ctx, &host).await;
                host.cloud_sync.append_payment_headers(&mut resp.headers);
                if let Some((id, begin, wait)) = admission {
                    use std::io::Write;
                    let end = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default().as_micros();
                    let duration = begin.elapsed();
                    let _ = writeln!(std::io::stderr().lock(),
                        "lastdb_commit event=admission start_us={} duration_ns={} task={} id={id} permit_ns={}",
                        end.saturating_sub(duration.as_micros()), duration.as_nanos(),
                        tokio::task::id(), wait.as_nanos());
                }
                host.ops.record(&ops::Completed {
                    apps: false,
                    headers: &req.headers,
                    body: &req.body,
                    call,
                    status: resp.status,
                    elapsed: started.elapsed(),
                });
                drop((req, lease));
                comp.resume(stream, move |mut socket, _| {
                    let res = uds_http::finish_connection(&mut socket, &resp);
                    drop((resp, slot));
                    log_io(&res);
                });
            }
            .in_current_span(),
        );
    }
}

// The isolated diagnostic driver numbers its requests. Never emit a header string.
fn diagnostic_start(req: &UdsRequest) -> Option<(u64, Instant)> {
    static TIMING: OnceLock<bool> = OnceLock::new();
    if !*TIMING.get_or_init(|| {
        std::env::var("LASTDB_COMMIT_TIMING").as_deref() == Ok("1")
            && std::env::var("LASTDB_ISOLATED_COPY").as_deref() == Ok("1")
    }) {
        return None;
    }
    Some((req.header("x-request-id")?.parse().ok()?, Instant::now()))
}

struct Deferred {
    stream: UnixStream,
    comp: ConnectionWork,
    lease: OwnedSemaphorePermit,
    req: UdsRequest,
    ctx: AccessContext,
    call: ops::CallLabel,
    matched: Matched,
    started: Instant,
}

/// `/api/v2/health` takes no body, as every `Body::None` route.
fn health_body_refusal(matched: &uds_router::Matched, req: &UdsRequest) -> Option<Error> {
    if !matched.is::<HealthRoute>() {
        return None;
    }
    route_body::no_body::<HealthRoute>(req).err()
}
