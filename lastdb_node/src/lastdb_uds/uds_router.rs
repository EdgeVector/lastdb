//! Request router and database-scope path helpers for the LastDB Mini Unix-domain socket.

use std::io;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use super::uds_http::{UdsRequest, UdsResponse};

pub use lastdb_api::limits::routes::{
    APP_BIND as APP_BIND_PATH, CLOUD_WAKE as CLOUD_WAKE_PATH, DATABASES as DATABASES_PATH,
    DATABASE_SCOPE_PREFIX,
};
pub use lastdb_api::limits::sockets::{
    APP_SOCKET_FILE_NAME, LEGACY_OWNER_SOCKET_FILE_NAME, OWNER_SOCKET_FILE_NAME as SOCKET_FILE_NAME,
};
pub use lastdb_api::version::API_VERSION;

const SOCKET_TMP_SUFFIX: &str = ".tmp";
const MAX_SOCKET_PATH_LEN: usize = 103;

/// The owner socket of the node in `home`: `owner.sock`, or the old `folddb.sock` when only
/// that one exists (a node from before the rename, for example after a rollback).
pub fn socket_path(home: &Path) -> PathBuf {
    let path = home.join(SOCKET_FILE_NAME);
    let legacy = home.join(LEGACY_OWNER_SOCKET_FILE_NAME);
    if !path.exists() && legacy.exists() {
        legacy
    } else {
        path
    }
}

fn check_len(path: &Path) -> io::Result<()> {
    let len = path.as_os_str().len();
    if len <= MAX_SOCKET_PATH_LEN {
        return Ok(());
    }
    let msg = format!(
        "socket path is {len} bytes, exceeds the {MAX_SOCKET_PATH_LEN}-byte sockaddr_un limit"
    );
    Err(io::Error::new(io::ErrorKind::InvalidInput, msg))
}

fn tmp_socket_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map_or_else(|| SOCKET_FILE_NAME.into(), |s| s.to_string_lossy());
    path.with_file_name(format!("{name}{SOCKET_TMP_SUFFIX}"))
}

pub fn preflight_data_dir(home: &Path) -> io::Result<()> {
    // The longest socket name the daemon binds in `home` sets the limit.
    let name = [
        SOCKET_FILE_NAME,
        LEGACY_OWNER_SOCKET_FILE_NAME,
        APP_SOCKET_FILE_NAME,
    ]
    .into_iter()
    .max_by_key(|name| name.len())
    .unwrap_or(SOCKET_FILE_NAME);
    let worst = home.join(name);
    if tmp_socket_path(&worst).as_os_str().len() <= MAX_SOCKET_PATH_LEN {
        return Ok(());
    }
    let max_dir = MAX_SOCKET_PATH_LEN - (name.len() + SOCKET_TMP_SUFFIX.len() + 1);
    let msg = format!(
        "home {} is too deep to host a Unix control socket: its socket path {} is {} bytes, and binding needs {} more for the atomic temp sibling, over the {MAX_SOCKET_PATH_LEN}-byte sockaddr_un limit. Use a home at most {max_dir} bytes long.",
        home.display(), worst.display(), worst.as_os_str().len(), SOCKET_TMP_SUFFIX.len()
    );
    Err(io::Error::new(io::ErrorKind::InvalidInput, msg))
}

fn remove_stale_socket(path: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => std::fs::remove_file(path),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("refusing to remove non-socket file at {}", path.display()),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub(super) fn bind_socket_listener(path: PathBuf) -> io::Result<(PathBuf, UnixListener)> {
    let tmp = tmp_socket_path(&path);
    check_len(&path)?;
    check_len(&tmp)?;
    if UnixStream::connect(&path).is_ok() {
        let msg = format!(
            "a live node is already listening on {} — refusing to take over its socket",
            path.display()
        );
        return Err(io::Error::new(io::ErrorKind::AddrInUse, msg));
    }
    remove_stale_socket(&tmp)?;
    remove_stale_socket(&path)?;
    let listener = UnixListener::bind(&tmp)?;
    let perm = std::fs::Permissions::from_mode(0o600);
    if let Err(e) = std::fs::set_permissions(&tmp, perm).and_then(|()| std::fs::rename(&tmp, &path))
    {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok((path, listener))
}

pub(super) fn record_fd_exhaustion(
    ep: &mut Option<(Instant, Instant, u64)>,
    err: &io::Error,
) -> Duration {
    let now = Instant::now();
    let (_, last, n) = ep.get_or_insert((now, now, 0));
    *n = n.saturating_add(1);
    let shift = u32::try_from(*n - 1).unwrap_or(31).min(31);
    if *n == 1 {
        tracing::error!(error = %err, "control-socket accept hit fd exhaustion; backing off");
    } else if now.duration_since(*last) >= Duration::from_secs(30) {
        *last = now;
        tracing::warn!(error = %err, failed_accepts = *n, "control-socket accept still out of fds");
    }
    Duration::from_millis(50)
        .saturating_mul(1_u32 << shift)
        .min(Duration::from_secs(1))
}

pub fn valid_selector(selector: &str) -> bool {
    crate::profile::valid_label_64(selector)
}

pub fn split_database_path(target: &str) -> Option<(&str, &str)> {
    target
        .strip_prefix(DATABASE_SCOPE_PREFIX)?
        .split_once('/')
        .filter(|(s, _)| valid_selector(s))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataRoute {
    ListSchemas,
    GetSchema,
    AppsDeclareSchema,
    SeedSystemSchema,
    DropSchema,
    Status,
    Ops,
    AdminShed,
    AutoIdentity,
    BootIdentity,
    PrepareStop,
    PrepareStopCancel,
    DbSchemas,
    DbFlush,
    DbCleanup,
    DbNativeStatus,
    DbDeleteLedger,
    DbSchemaRetention,
    DbAlternateIndex,
    BackupSnapshot,
    CloudWake,
    V1Read,
    V1Write,
    V1AppBind,
    V1Changes,
    V1Databases,
    V1Mailbox,
    AppRegister,
    AppUnregister,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlRoute {
    Health,
    Version,
    Database,
    AppBind,
    Data(DataRoute),
    MethodNotAllowed { allow: &'static str },
    NotFound,
}

pub fn route(req: &UdsRequest) -> ControlRoute {
    use DataRoute::*;
    if req.target == DATABASES_PATH || req.target.starts_with(DATABASE_SCOPE_PREFIX) {
        return ControlRoute::Database;
    }
    let path = req.target.split(['?', '#']).next().unwrap_or(&req.target);
    let m = req.method.as_str();
    let check = |allow: &'static str, r: ControlRoute| {
        if m == allow {
            r
        } else {
            ControlRoute::MethodNotAllowed { allow }
        }
    };
    match path {
        "/health" => return check("GET", ControlRoute::Health),
        "/api/version" => return check("GET", ControlRoute::Version),
        APP_BIND_PATH => return check("POST", ControlRoute::AppBind),
        "/api/db/native-status" | "/api/db/cleanup" | "/api/backup/snapshot" => {
            let d = match path {
                "/api/db/cleanup" => DbCleanup,
                "/api/backup/snapshot" => BackupSnapshot,
                _ => DbNativeStatus,
            };
            return if matches!(m, "GET" | "POST") {
                ControlRoute::Data(d)
            } else {
                ControlRoute::MethodNotAllowed { allow: "GET, POST" }
            };
        }
        _ => {}
    }
    let exact = match path {
        "/api/schemas" => Some(("GET", ListSchemas)),
        "/api/apps/declare-schema" => Some(("POST", AppsDeclareSchema)),
        "/api/schemas/seed-system" => Some(("POST", SeedSystemSchema)),
        "/api/schemas/drop" => Some(("POST", DropSchema)),
        "/api/status" => Some(("GET", Status)),
        "/api/ops" => Some(("GET", Ops)),
        "/api/admin/shed" => Some(("POST", AdminShed)),
        CLOUD_WAKE_PATH => Some(("POST", CloudWake)),
        "/api/db/schemas" => Some(("GET", DbSchemas)),
        "/api/db/flush" => Some(("POST", DbFlush)),
        "/api/db/delete-ledger" => Some(("GET", DbDeleteLedger)),
        "/api/db/schema-retention" => Some(("POST", DbSchemaRetention)),
        "/api/db/alternate-index" => Some(("POST", DbAlternateIndex)),
        "/v1/read" => Some(("POST", V1Read)),
        "/v1/write" => Some(("POST", V1Write)),
        "/v1/x/app_bind" => Some(("POST", V1AppBind)),
        "/v1/x/changes" => Some(("POST", V1Changes)),
        "/v1/x/databases" => Some(("POST", V1Databases)),
        "/v1/x/mailbox" => Some(("POST", V1Mailbox)),
        "/api/apps/register" => Some(("POST", AppRegister)),
        "/api/apps/unregister" => Some(("POST", AppUnregister)),
        "/api/system/auto-identity" => Some(("GET", AutoIdentity)),
        "/api/system/boot-identity" => Some(("GET", BootIdentity)),
        "/api/system/prepare-stop" => Some(("POST", PrepareStop)),
        "/api/system/prepare-stop/cancel" => Some(("POST", PrepareStopCancel)),
        _ if path
            .strip_prefix("/api/schema/")
            .is_some_and(|r| !r.is_empty() && !r.contains('/')) =>
        {
            Some(("GET", GetSchema))
        }
        _ => None,
    };
    exact.map_or(ControlRoute::NotFound, |(allow, d)| {
        check(allow, ControlRoute::Data(d))
    })
}

fn instance_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| {
        format!(
            "{}-{}",
            std::process::id(),
            fold_db::clock::unix_nanos_wide()
        )
    })
}

fn capabilities_map() -> std::collections::BTreeMap<String, bool> {
    lastdb_api::version::CAPABILITIES
        .iter()
        .map(|&name| (name.to_owned(), true))
        .collect()
}

fn extensions_vec() -> Vec<String> {
    lastdb_api::version::EXTENSIONS
        .iter()
        .map(|&name| name.to_owned())
        .collect()
}

fn json_200<T: serde::Serialize>(body: &T) -> UdsResponse {
    let bytes = serde_json::to_vec(body).unwrap_or_default();
    UdsResponse::new(200, "OK", bytes).with_header("Content-Type", "application/json")
}

pub fn health_response(requires_recovery: bool) -> UdsResponse {
    if requires_recovery {
        let reply = lastdb_api::HealthErrorReply {
            status: "error".to_owned(),
            error: "storage_requires_recovery".to_owned(),
        };
        let bytes = serde_json::to_vec(&reply).unwrap_or_default();
        return UdsResponse::new(503, "Service Unavailable", bytes)
            .with_header("Content-Type", "application/json");
    }
    json_200(&lastdb_api::HealthOkReply {
        status: "ok".to_owned(),
        api_version: API_VERSION,
        capabilities: capabilities_map(),
        extensions: extensions_vec(),
        instance_id: instance_id().to_owned(),
    })
}

pub fn version_response() -> UdsResponse {
    json_200(&lastdb_api::VersionReply {
        ok: true,
        api_version: API_VERSION,
        build: crate::version::build_version().to_owned(),
        capabilities: capabilities_map(),
        extensions: extensions_vec(),
        instance_id: instance_id().to_owned(),
        min_supported_api_version: crate::version::MIN_SUPPORTED_API_VERSION,
        app_api_version: crate::version::APP_API_VERSION,
        min_supported_app_api_version: crate::version::MIN_SUPPORTED_APP_API_VERSION,
        current_outbox_format_version: crate::version::CURRENT_OUTBOX_FORMAT_VERSION,
        min_supported_outbox_format_version: crate::version::MIN_SUPPORTED_OUTBOX_FORMAT_VERSION,
    })
}

pub fn method_not_allowed_response(allow: &str) -> UdsResponse {
    UdsResponse::new(405, "Method Not Allowed", b"Method Not Allowed".to_vec())
        .with_header("Allow", allow.to_string())
}
