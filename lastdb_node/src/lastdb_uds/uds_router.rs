//! Request router and database-scope path helpers for the LastDB Mini Unix-domain socket.

use std::io;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use lastdb_api::route::{RouteInfo, ROUTES};
use lastdb_api::{Error, ErrorCode};

use super::uds_http::{envelope_response, UdsRequest, UdsResponse};

pub use lastdb_api::limits::routes::{
    APP_BIND as APP_BIND_PATH, CLOUD_WAKE as CLOUD_WAKE_PATH, DATABASES as DATABASES_PATH,
    DATABASE_SCOPE_PREFIX,
};
pub use lastdb_api::limits::sockets::{
    APP_SOCKET_FILE_NAME, OWNER_SOCKET_FILE_NAME as SOCKET_FILE_NAME,
};
pub use lastdb_api::version::API_VERSION;

const SOCKET_TMP_SUFFIX: &str = ".tmp";
const MAX_SOCKET_PATH_LEN: usize = 103;

/// The owner socket of the node in `home`.
pub fn socket_path(home: &Path) -> PathBuf {
    home.join(SOCKET_FILE_NAME)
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
    let name = [SOCKET_FILE_NAME, APP_SOCKET_FILE_NAME]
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

/// A request matched to one contract route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matched {
    pub info: &'static RouteInfo,
    /// The `{database}` path segment.
    pub database: Option<String>,
    /// The `{name}` path segment, as sent (percent-encoded).
    pub name: Option<String>,
}

impl Matched {
    /// True when this request is the route `R`.
    #[must_use]
    pub fn is<R: lastdb_api::Route>(&self) -> bool {
        self.info.operation_id == R::INFO.operation_id
    }
}

/// Where the router sends one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Routed {
    Route(Matched),
    /// The path is a route, the method is not. `allow` lists the methods of that path.
    MethodNotAllowed {
        allow: String,
    },
    NotFound,
}

/// Match the path of `info` against the segments of a request path.
fn match_path(info: &'static RouteInfo, segments: &[&str]) -> Option<Matched> {
    let template: Vec<&str> = info.path.split('/').collect();
    if template.len() != segments.len() {
        return None;
    }
    let mut matched = Matched {
        info,
        database: None,
        name: None,
    };
    for (want, got) in template.iter().zip(segments) {
        match *want {
            "{database}" if valid_selector(got) => matched.database = Some((*got).to_owned()),
            "{name}" if !got.is_empty() => matched.name = Some((*got).to_owned()),
            "{database}" | "{name}" => return None,
            literal if literal == *got => {}
            _ => return None,
        }
    }
    Some(matched)
}

/// Route one request through the contract's route list.
pub fn route(req: &UdsRequest) -> Routed {
    let path = req.target.split(['?', '#']).next().unwrap_or(&req.target);
    let segments: Vec<&str> = path.split('/').collect();
    let mut allow: Vec<&'static str> = Vec::new();
    for info in ROUTES {
        let Some(matched) = match_path(info, &segments) else {
            continue;
        };
        if info.method.as_str() == req.method {
            return Routed::Route(matched);
        }
        if !allow.contains(&info.method.as_str()) {
            allow.push(info.method.as_str());
        }
    }
    if allow.is_empty() {
        Routed::NotFound
    } else {
        Routed::MethodNotAllowed {
            allow: allow.join(", "),
        }
    }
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
        return envelope_response(
            503,
            Error::new(ErrorCode::Busy, "storage_requires_recovery"),
        );
    }
    json_200(&lastdb_api::HealthOkReply {
        status: lastdb_api::owner::HealthStatusOk,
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
        app_api_version: crate::version::APP_API_VERSION,
    })
}

pub fn method_not_allowed_response(allow: &str) -> UdsResponse {
    envelope_response(
        405,
        Error::new(
            ErrorCode::InvalidRequest,
            format!("method not allowed; this path takes {allow}"),
        ),
    )
    .with_header("Allow", allow.to_owned())
}

pub fn not_found_response() -> UdsResponse {
    envelope_response(
        404,
        Error::new(ErrorCode::NotFound, "no route has this path"),
    )
}
