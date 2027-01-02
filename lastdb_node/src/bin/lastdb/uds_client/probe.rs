//! Find the owner socket and ask whether a node answers on it, and which build serves.

use lastdb_api::limits::headers::X_LASTDB_APP;
use lastdb_api::limits::sockets::OWNER_SOCKET_FILE_NAME;
use lastdb_api::route::{AppVersionRoute, HealthRoute};
use lastdb_api::version::AppVersionReply;
use lastdb_api::{Error, ErrorCode, LaunchEnvironment, Route};
use std::io::ErrorKind;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::time::Duration;

use super::{describe, Client};

pub(crate) fn probe_health(socket: &Path) -> Result<(), String> {
    Client::at(socket)
        .timeout(Duration::from_secs(2))
        .get::<HealthRoute>()
        .map(|_| ())
        .map_err(|error| describe(&error))
}

pub(crate) fn require_reachable(socket: &Path) -> Result<(), String> {
    probe_health(socket).map_err(|_| {
        format!(
            "lastdbd not reachable at {} — start the daemon first",
            socket.display()
        )
    })
}

/// The socket the CLI talks to in `home`: `LASTDB_SOCKET_PATH` when `data_dir_given` is false,
/// otherwise `<home>/owner.sock`.
fn resolve_client_socket(home: &Path, data_dir_given: bool) -> Result<(PathBuf, bool), String> {
    let env_sock = (!data_dir_given)
        .then(|| std::env::var_os(lastdb_api::limits::sockets::SOCKET_RULE.path_env))
        .flatten()
        .filter(|v| !v.is_empty());
    match env_sock {
        Some(p) => Ok((lastdb_node::profile::paths::expand_tilde_path(p)?, true)),
        None => Ok((home.join(OWNER_SOCKET_FILE_NAME), false)),
    }
}

/// The home and the owner socket the CLI talks to. `LASTDB_SOCKET_PATH` names the socket
/// when no `--data-dir` is given.
pub(crate) fn resolve_client_home_and_socket(
    data_dir: Option<PathBuf>,
) -> Result<(PathBuf, PathBuf), String> {
    let data_dir_given = data_dir.is_some();
    let home = lastdb_node::host::resolve_home(data_dir)?;
    let (sock, _) = resolve_client_socket(&home, data_dir_given)?;
    Ok((home, sock))
}

/// The build that serves registry commands, where its build string came from, the app API
/// version it serves, and the resolved daemon socket path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunningNode {
    pub(crate) build: String,
    /// `socket` (the running node answered), `lastdbd` (the sibling binary), or `cli`.
    pub(crate) source: &'static str,
    pub(crate) app_api_version: u32,
    pub(crate) socket: PathBuf,
}

enum ConnectProbe {
    Absent,
    Connected,
    Failed,
}

fn query_app_version(socket: &Path, from_env: bool) -> Result<AppVersionReply, Error> {
    let client = Client::at(socket)
        .any_build()
        .timeout(Duration::from_secs(2));
    match client.get::<AppVersionRoute>() {
        Err(error)
            if from_env
                && error.code == ErrorCode::PermissionDenied
                && error.message == "the app socket needs a registered app" =>
        {
            let Some(app) = std::env::var(LaunchEnvironment::LASTDB_APP)
                .ok()
                .map(|val| val.trim().to_owned())
                .filter(|val| !val.is_empty() && !val.contains(['\r', '\n']))
            else {
                return Err(error);
            };
            client.header(X_LASTDB_APP, app).get::<AppVersionRoute>()
        }
        reply => reply,
    }
}

fn connect_failed(error: &Error) -> bool {
    error.code == ErrorCode::Internal
        && error
            .message
            .starts_with("failed to connect to daemon socket at ")
}

fn probe_connect(socket: &Path, from_env: bool) -> ConnectProbe {
    match UnixStream::connect(socket) {
        Ok(_) => ConnectProbe::Connected,
        Err(err)
            if matches!(
                err.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) || (err.kind() == ErrorKind::PermissionDenied
                && !from_env
                && crate::app_sandbox::caller_is_sandboxed()) =>
        {
            ConnectProbe::Absent
        }
        Err(_) => ConnectProbe::Failed,
    }
}

fn valid_running_node(socket: PathBuf, version: AppVersionReply) -> Result<RunningNode, String> {
    if version.app_api_version == 0 || version.build.trim().is_empty() {
        let error = Error::new(
            ErrorCode::VersionMismatch,
            format!(
                "cannot determine app API version of daemon at {}: invalid version reply",
                socket.display()
            ),
        );
        return Err(describe(&error));
    }
    Ok(RunningNode {
        build: version.build,
        source: "socket",
        app_api_version: version.app_api_version,
        socket,
    })
}

fn negotiation_error(socket: &Path, error: &Error) -> String {
    let shown = socket.display().to_string();
    let mapped = if error.code == ErrorCode::NotFound {
        Error::new(
            ErrorCode::VersionMismatch,
            format!(
                "cannot determine app API version of daemon at {shown}: this lastdb is build {} (app API {}) and the daemon serves no {} route",
                lastdb_node::version::build_version(),
                lastdb_api::APP_API_VERSION,
                AppVersionRoute::PATH,
            ),
        )
    } else if error.message.contains(super::NOT_THE_CONTRACT) {
        Error::new(
            ErrorCode::VersionMismatch,
            format!(
                "cannot determine app API version of daemon at {shown}: {}",
                error.message
            ),
        )
    } else {
        let message = if error.message.contains(&shown) {
            format!(
                "cannot determine app API version of daemon: {}",
                error.message
            )
        } else {
            format!(
                "cannot determine app API version of daemon at {shown}: {}",
                error.message
            )
        };
        Error::new(error.code, message)
    };
    describe(&mapped)
}

fn offline_node(socket: PathBuf) -> RunningNode {
    let app_api_version = lastdb_api::APP_API_VERSION;
    let sibling = std::env::current_exe()
        .ok()
        .and_then(|e| e.parent().map(|p| p.join("lastdbd")));
    for c in sibling.into_iter().chain([PathBuf::from("lastdbd")]) {
        let Ok(out) = ProcessCommand::new(c)
            .arg("--version")
            .env("RUST_LOG", "off")
            .output()
        else {
            continue;
        };
        if !out.status.success() {
            continue;
        }
        for l in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(b) = l
                .trim()
                .strip_prefix("lastdbd ")
                .map(str::trim)
                .filter(|b| !b.is_empty())
            {
                return RunningNode {
                    build: b.to_owned(),
                    source: "lastdbd",
                    app_api_version,
                    socket,
                };
            }
        }
    }
    RunningNode {
        build: lastdb_node::version::build_version().to_owned(),
        source: "cli",
        app_api_version,
        socket,
    }
}

/// The running node's build and app API version from [`AppVersionRoute`] (or its alias form on
/// an older daemon) at the CLI's resolved socket. When no daemon is present or listening there,
/// returns the build of the sibling `lastdbd` (or of this CLI) and the compiled app API version
/// for offline catalog use; a timeout or failed negotiation with a running daemon is an error.
pub(crate) fn running_node(home: &Path) -> Result<RunningNode, String> {
    let (sock, from_env) = resolve_client_socket(home, crate::data_dir_from_args().is_some())?;
    match query_app_version(&sock, from_env) {
        Ok(version) => valid_running_node(sock, version),
        Err(error) if connect_failed(&error) => match probe_connect(&sock, from_env) {
            ConnectProbe::Absent => Ok(offline_node(sock)),
            ConnectProbe::Connected => match query_app_version(&sock, from_env) {
                Ok(version) => valid_running_node(sock, version),
                Err(retry_err) => Err(negotiation_error(&sock, &retry_err)),
            },
            ConnectProbe::Failed => Err(negotiation_error(&sock, &error)),
        },
        Err(error) => Err(negotiation_error(&sock, &error)),
    }
}

/// Read only the local owner's small version response. Fail open for offline commands.
/// Never echo server-provided text, commands or URLs into a terminal or MCP.
impl Client {
    pub(crate) fn payment_warning(self) -> Option<crate::payment_warning::Warning> {
        use super::framing;
        use lastdb_api::{route::VersionRoute, Method, Route};

        let client = self.timeout(Duration::from_millis(200));
        let request = client
            .request_bytes(Method::Get, VersionRoute::PATH, None)
            .ok()?;
        let raw = client.exchange(&request, false).ok()?;
        let mut fields = [httparse::EMPTY_HEADER; framing::MAX_HEADERS];
        let reply = framing::parse(&raw, &mut fields).ok()?;
        let header = |name: &str| {
            reply
                .headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        };
        let ms = |name: &str| header(name).and_then(|v| v.parse::<u64>().ok());
        let after_ms = ms("lastdb-billing-after-ms");
        match header("lastdb-cloud-sync") {
            Some("payment_failed") => {}
            Some("free_ended") => {
                return Some(crate::payment_warning::Warning::FreeEnded { after_ms })
            }
            Some(_) => return None,
            None => {
                return ms("lastdb-free-until-ms").map(|until_ms| {
                    crate::payment_warning::Warning::FreeEnding { until_ms }
                })
            }
        }
        // Accept only compiled-in origins, even when the socket was overridden.
        let dev = lastdb_node::cloud::billing_page(Some("dev"));
        Some(crate::payment_warning::Warning::PaymentFailed {
            page: if header("lastdb-payment-help") == Some(dev) {
                dev
            } else {
                lastdb_node::cloud::PAYMENT_HELP_URL
            },
            after_ms,
        })
    }
}
