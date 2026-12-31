//! In-repo reference relay for CI signed-log proofs.
//!
//! `reference_relay --listen 127.0.0.1:0 --data-dir DIR` prints the bound
//! address, then serves Direct Sync and the attachment routes and writes one line per request to stderr.
//! HTTP `nodeSignature` is verified, then access is gated by a per-database grant index built
//! from the creations and grants that the owners registered (rebuilt on open). Record payloads
//! are never decrypted or applied.

mod account;
mod auth;
mod blob_api;
mod blob_http;
mod blob_list;
mod blob_store;
mod cloud_log;
mod error;
mod gate;
mod grant_index;
mod handlers;
mod mailbox;
mod presign;
mod refusal;
mod request_log;
mod store;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Request};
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
use blob_list::blob_list;
use handlers::{database_named, AppState};
use mailbox::{mailbox_get, mailbox_put, MAILBOX_PATH};
use presign::{BLOB_BYTES_PATH, BLOB_UPLOAD_PATH};
use store::Store;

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
    /// Durable store root for the cloud log, the attachments, and the presign secret.
    #[arg(long)]
    data_dir: PathBuf,
    /// Refuse an upload larger than this many bytes, the way the LastDB Cloud
    /// relay does (HTTP 400, `invalid_request`, field `bytes`). No limit when absent.
    #[arg(long)]
    max_blob_bytes: Option<u64>,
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
    // lint:fn-size-ok the relay's one setup sequence (store, routes, listener).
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
    let mut grants = grant_index::GrantIndex::default();
    cloud_log::load_grants(store.root(), &mut grants).await;
    let cloud_log = cloud_log::CloudLog::new(store.root());
    let state = Arc::new(AppState {
        store,
        cloud_log,
        listen_addr: addr,
        secret,
        grants: Mutex::new(grants),
        blob_lock: Mutex::new(()),
        mailbox: Mutex::new(std::collections::HashMap::new()),
        max_blob_bytes: cli.max_blob_bytes,
    });
    let app = cloud_log::routes(protocol_routes(Router::new()))
        // The object-store stand-in behind the presigned URLs; not protocol routes.
        .route(
            &format!("{BLOB_UPLOAD_PATH}/{{database_id}}/{{token}}"),
            put(blob_upload),
        )
        .route(
            &format!("{BLOB_BYTES_PATH}/{{database_id}}/{{blob_id}}"),
            get(blob_bytes),
        )
        // The mailbox host stand-in: write-once sealed objects; not protocol routes.
        .route(MAILBOX_PATH, put(mailbox_put).get(mailbox_get))
        .layer(DefaultBodyLimit::max(PLATFORM_PAYLOAD_MAX_BYTES))
        .layer(middleware::from_fn_with_state(
            Arc::new(refusal::SeenNonces::default()),
            refusal::authenticate,
        ))
        .layer(middleware::from_fn(request_log::log_request))
        .with_state(state);
    axum::serve(listener, app)
        .await
        .map_err(|e| format!("serve: {e}"))
}

/// The routes of the relay protocol.
fn protocol_routes(router: Router<Arc<AppState>>) -> Router<Arc<AppState>> {
    let path = Route::path;
    router
        .route(
            path(Route::AccountDatabases),
            post(account::databases).layer(middleware::from_fn(run_detached)),
        )
        .route(
            path(Route::AttachmentPut),
            post(blob_put).layer(middleware::from_fn(run_detached)),
        )
        .route(path(Route::AttachmentGet), post(blob_get))
        .route(path(Route::AttachmentList), post(blob_list))
        .route(path(Route::DatabaseNamed), post(database_named))
}

/// A route that changes the store runs to its end even when the caller goes away. The server
/// drops the future of a request whose connection closed, and such a handler can stop between two
/// of its steps, which leaves an object without its lease or its directory file. A node killed in the middle of a call closes
/// its connection that way. The spawned task finishes the handler, and its answer is dropped
/// when nobody waits for it any more.
async fn run_detached(request: Request, next: Next) -> Response {
    // lint:spawn-bare-ok: reference_relay local ceiling excludes tracing; request_log writes stderr lines
    tokio::spawn(next.run(request)).await.unwrap_or_else(|_| {
        error::ApiError::unavailable(relay_protocol::error_fields::STORAGE).into_response()
    })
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
