//! In-repo reference relay for CI signed-log proofs.
//!
//! `reference_relay --listen 127.0.0.1:0 --data-dir DIR` prints the bound
//! address, then serves every `relay_protocol::Route` and writes one line per request to stderr. HTTP `nodeSignature` is
//! verified, then access is gated by a per-database grant index built from
//! publisher-signed `birth` / `grant` entries (rebuilt from the stored logs on
//! open). No `AcceptEntry`: record payloads are never decrypted or applied.

mod auth;
mod blob_api;
mod blob_http;
mod blob_reclaim;
mod blob_store;
mod error;
mod gate;
mod grant_index;
mod grant_load;
mod handlers;
mod heads;
mod mailbox;
mod presign;
mod protocols;
mod refusal;
mod request_log;
mod reset;
mod segment;
mod segment_api;
mod store;
mod store_read;
mod trim;
mod trim_plan;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::HeaderValue;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::Router;
use clap::Parser;
use relay_protocol::Route;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use blob_api::{blob_get, blob_put};
use blob_http::{blob_bytes, blob_upload};
use blob_reclaim::{blob_drop, blob_list};
use handlers::{log_append, log_changed, log_read, log_streams, AppState};
use mailbox::{mailbox_get, mailbox_put, MAILBOX_PATH};
use presign::{BLOB_BYTES_PATH, BLOB_UPLOAD_PATH};
use reset::database_reset;
use store::Store;
use trim::log_trim;

/// The hosted relay runs on AWS Lambda, which takes at most 6 MB in one request and returns at
/// most 6 MB in one response. That is the protocol's only request and response size
/// (`docs/designs/relay-protocol.md`, "Sizes"), and this relay holds both to it so a node that
/// works here works there. Blob bodies are not buffered and not bound by it; each upload is bound
/// by the size its `blob.put` begin declared.
pub(crate) use relay_protocol::PLATFORM_PAYLOAD_MAX_BYTES;

#[derive(Parser, Debug)]
#[command(name = "reference_relay")]
struct Cli {
    /// Bind address (`127.0.0.1:0` lets the OS pick a free port).
    #[arg(long, default_value = "127.0.0.1:0")]
    listen: SocketAddr,
    /// Durable store root for logs, blobs, and the presign secret.
    #[arg(long)]
    data_dir: PathBuf,
    /// Refuse a `blob.put` begin for a blob larger than this many bytes, the way the LastDB Cloud
    /// relay does (HTTP 400, `invalid_request`, field `bytes`). No limit when absent.
    #[arg(long)]
    max_blob_bytes: Option<u64>,
    /// `ROUTE=FIELD`, for example `log/streams=provider.dynamo.conflict`: answer the first request
    /// of that route with HTTP 429 `rate_limited` and that field, as the LastDB Cloud relay does when a
    /// transaction collides (`quota.bytes` for a quota refusal). Later requests are served. May be
    /// repeated. Only the retry proof uses it.
    #[arg(long, value_name = "ROUTE=FIELD")]
    refuse_first: Vec<String>,
    /// Read an upload body at most this many bytes a second (a slow uplink). Only the proof uses it.
    #[arg(long)]
    upload_bytes_per_second: Option<u64>,
    /// Slow only this many uploads, the first ones (a slow connection on a fast link). Without it
    /// `--upload-bytes-per-second` slows every upload. Only the proof uses it.
    #[arg(long, requires = "upload_bytes_per_second")]
    upload_slow_connections: Option<u64>,
    /// After this many bytes of an upload body, stop reading it and hold the connection (a stalled
    /// uplink). Only the proof uses it.
    #[arg(long)]
    upload_stall_after: Option<u64>,
    /// `close-once`: drop the connection of the first large upload after part of its body (the
    /// object store closed it). `400`: answer every large upload with HTTP 400 (BadDigest). Only
    /// the proof uses it.
    #[arg(long, value_parser = ["close-once", "400"])]
    upload_fault: Option<String>,
    /// Send a download of 256 KiB or more at most this many bytes a second (a connection that
    /// trickles, or a slow link). Only the proof uses it.
    #[arg(long)]
    download_bytes_per_second: Option<u64>,
    /// Slow only this many downloads, the first ones (a slow connection on a fast link). Without
    /// it `--download-bytes-per-second` slows every download. Only the proof uses it.
    #[arg(long, requires = "download_bytes_per_second")]
    download_slow_connections: Option<u64>,
    /// Answer a `Range` request with HTTP 200 and the whole file, as a store does that does not
    /// serve ranges. Only the proof uses it.
    #[arg(long)]
    download_ignore_range: bool,
}

/// Run the independent reference-relay program with its full CLI.
pub async fn run() -> Result<(), String> {
    serve(Cli::parse(), false, None).await
}

/// Serve the SDK relay on this machine. Its store belongs to this dev session.
pub async fn serve_local(data_dir: PathBuf, port: u16) -> Result<(), String> {
    serve_local_ready(data_dir, port, None).await
}

/// [`serve_local`], and send the bound address before accepting. `port` 0
/// picks a free port. The sender fires once, after the socket is bound.
pub async fn serve_local_ready(
    data_dir: PathBuf,
    port: u16,
    ready: Option<tokio::sync::oneshot::Sender<SocketAddr>>,
) -> Result<(), String> {
    let args = [
        std::ffi::OsString::from("reference_relay"),
        "--data-dir".into(),
        data_dir.into_os_string(),
    ];
    let mut cli = Cli::try_parse_from(args).map_err(|error| error.to_string())?;
    cli.listen = ([127, 0, 0, 1], port).into();
    serve(cli, true, ready).await
}

async fn serve(
    cli: Cli,
    announce_file: bool,
    ready: Option<tokio::sync::oneshot::Sender<SocketAddr>>,
) -> Result<(), String> {
    // lint:fn-size-ok the relay's one setup sequence (store, routes, listener); unchanged in
    // shape, one line longer since the revision header became fixed.
    let announced =
        HeaderValue::from_str(&relay_protocol::v1::revision()).map_err(|e| e.to_string())?;
    let store = Store::open(cli.data_dir.clone())
        .await
        .map_err(|e| format!("open data-dir: {e:?}"))?;
    let secret = load_or_create_secret(store.root()).await?;
    let listener = TcpListener::bind(cli.listen)
        .await
        .map_err(|e| format!("bind {}: {e}", cli.listen))?;
    let addr = listener
        .local_addr()
        .map_err(|e| format!("local_addr: {e}"))?;
    if announce_file {
        let temporary = cli.data_dir.join("address.new");
        tokio::fs::write(&temporary, addr.port().to_string())
            .await
            .map_err(|e| e.to_string())?;
        tokio::fs::rename(temporary, cli.data_dir.join("address"))
            .await
            .map_err(|e| e.to_string())?;
    }
    if let Some(ready) = ready {
        let _ = ready.send(addr);
    }
    println!("{addr}");
    let grants = grant_load::rebuild(store.root()).await;
    let state = Arc::new(AppState {
        store,
        listen_addr: addr,
        secret,
        grants: Mutex::new(grants),
        trim_lock: Mutex::new(()),
        blob_lock: Mutex::new(()),
        mailbox: Mutex::new(std::collections::HashMap::new()),
        max_blob_bytes: cli.max_blob_bytes,
        upload_bytes_per_second: cli.upload_bytes_per_second,
        upload_slow_connections: cli.upload_slow_connections,
        uploads_seen: std::sync::atomic::AtomicU64::new(0),
        upload_stall_after: cli.upload_stall_after,
        upload_fault: cli.upload_fault,
        upload_fault_done: std::sync::atomic::AtomicBool::new(false),
        download_bytes_per_second: cli.download_bytes_per_second,
        download_slow_connections: cli.download_slow_connections,
        downloads_seen: std::sync::atomic::AtomicU64::new(0),
        download_ignore_range: cli.download_ignore_range,
    });
    let refusals = refusal::Refusals::parse(&cli.refuse_first)?;
    let app = Router::new()
        .route(
            Route::LogAppend.path(),
            post(log_append).layer(middleware::from_fn(run_detached)),
        )
        .route(Route::LogRead.path(), post(log_read))
        .route(Route::LogStreams.path(), post(log_streams))
        .route(Route::LogChanged.path(), post(log_changed))
        .route(
            Route::LogTrim.path(),
            post(log_trim).layer(middleware::from_fn(run_detached)),
        )
        .route(
            Route::BlobPut.path(),
            post(blob_put).layer(middleware::from_fn(run_detached)),
        )
        .route(Route::BlobGet.path(), post(blob_get))
        .route(Route::BlobList.path(), post(blob_list))
        .route(
            Route::BlobDrop.path(),
            post(blob_drop).layer(middleware::from_fn(run_detached)),
        )
        .route(
            Route::DatabaseReset.path(),
            post(database_reset).layer(middleware::from_fn(run_detached)),
        )
        // Protocol 1, served beside protocol 2 until no released LastDB speaks it.
        .route(
            relay_protocol::v1::path(Route::LogAppend),
            post(log_append).layer(middleware::from_fn(run_detached)),
        )
        .route(relay_protocol::v1::path(Route::LogRead), post(log_read))
        .route(
            relay_protocol::v1::path(Route::LogStreams),
            post(log_streams),
        )
        .route(
            relay_protocol::v1::path(Route::LogChanged),
            post(log_changed),
        )
        .route(
            relay_protocol::v1::path(Route::LogTrim),
            post(log_trim).layer(middleware::from_fn(run_detached)),
        )
        .route(
            relay_protocol::v1::path(Route::BlobPut),
            post(blob_put).layer(middleware::from_fn(run_detached)),
        )
        .route(relay_protocol::v1::path(Route::BlobGet), post(blob_get))
        .route(relay_protocol::v1::path(Route::BlobList), post(blob_list))
        .route(
            relay_protocol::v1::path(Route::BlobDrop),
            post(blob_drop).layer(middleware::from_fn(run_detached)),
        )
        .route(
            relay_protocol::v1::path(Route::DatabaseReset),
            post(database_reset).layer(middleware::from_fn(run_detached)),
        )
        // The object-store stand-in behind the presigned URLs; not protocol routes.
        .route(
            &format!("{BLOB_UPLOAD_PATH}/{{database_id}}/{{token}}"),
            put(blob_upload),
        )
        .route(
            &format!("{BLOB_BYTES_PATH}/{{database_id}}/{{sha256}}"),
            get(blob_bytes),
        )
        // The mailbox host stand-in: write-once sealed objects; not protocol routes.
        .route(MAILBOX_PATH, put(mailbox_put).get(mailbox_get))
        .layer(DefaultBodyLimit::max(PLATFORM_PAYLOAD_MAX_BYTES))
        .layer(middleware::from_fn_with_state(
            refusals,
            refusal::auth_and_refuse,
        ))
        .layer(middleware::from_fn_with_state(announced, announce_revision))
        .layer(middleware::from_fn(request_log::log_request))
        .with_state(state);
    axum::serve(listener, app)
        .await
        .map_err(|e| format!("serve: {e}"))
}

/// A route that changes the store runs to its end even when the caller goes away. The server
/// drops the future of a request whose connection closed, and such a handler can stop between two
/// of its steps: a `log.append` of a segment that wrote the item and did not yet move the head
/// left an item above the head, and every later append of that stream was a conflict
/// (`segment.first_seq`) until the relay restarted. A node killed in the middle of a call closes
/// its connection that way. The spawned task finishes the handler, and its answer is dropped
/// when nobody waits for it any more.
async fn run_detached(request: Request, next: Next) -> Response {
    // lint:spawn-bare-ok: reference_relay local ceiling excludes tracing; request_log writes stderr lines
    tokio::spawn(next.run(request)).await.unwrap_or_else(|_| {
        error::ApiError::unavailable(relay_protocol::error_fields::STORAGE).into_response()
    })
}

/// Every answer of a protocol 1 route, a refusal included, names the last revision of protocol 1
/// (`relay_protocol::v1::answer_headers::REVISION`). Protocol 2 has no such header.
/// The object-store stand-in routes are not protocol routes and do not.
async fn announce_revision(
    State(announced): State<HeaderValue>,
    request: Request,
    next: Next,
) -> Response {
    let protocol = relay_protocol::v1::route_from_path(request.uri().path()).is_some();
    let mut response = next.run(request).await;
    if protocol {
        response
            .headers_mut()
            .insert(relay_protocol::v1::answer_headers::REVISION, announced);
    }
    response
}

async fn load_or_create_secret(root: &std::path::Path) -> Result<Vec<u8>, String> {
    let path = root.join("presign.secret");
    if path.exists() {
        let hex = tokio::fs::read_to_string(&path)
            .await
            .map_err(|e| format!("read presign.secret: {e}"))?;
        return presign::secret_from_hex(hex.trim()).map_err(|e| format!("presign.secret: {e:?}"));
    }
    let hex = presign::new_secret_hex();
    tokio::fs::write(&path, &hex)
        .await
        .map_err(|e| format!("write presign.secret: {e}"))?;
    presign::secret_from_hex(&hex).map_err(|e| format!("presign.secret: {e:?}"))
}
