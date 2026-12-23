//! Find the owner socket and ask whether a node answers on it, and which build serves.

use lastdb_api::limits::sockets::OWNER_SOCKET_FILE_NAME;
use lastdb_api::route::{AppVersionRoute, HealthRoute};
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

/// The home and the owner socket the CLI talks to. `LASTDB_SOCKET_PATH` names the socket
/// when no `--data-dir` is given.
pub(crate) fn resolve_client_home_and_socket(
    data_dir: Option<PathBuf>,
) -> Result<(PathBuf, PathBuf), String> {
    let env_sock = data_dir
        .is_none()
        .then(|| std::env::var_os(lastdb_api::limits::sockets::SOCKET_RULE.path_env))
        .flatten()
        .filter(|v| !v.is_empty());
    let home = lastdb_node::host::resolve_home(data_dir)?;
    let sock = match env_sock {
        Some(p) => lastdb_node::profile::paths::expand_tilde_path(p)?,
        None => home.join(OWNER_SOCKET_FILE_NAME),
    };
    Ok((home, sock))
}

/// The build that serves registry commands, where its build string came from, and the app
/// API version it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunningNode {
    pub(crate) build: String,
    /// `socket` (the running node answered), `lastdbd` (the sibling binary), or `cli`.
    pub(crate) source: &'static str,
    pub(crate) app_api_version: u32,
}

/// The running node's build and app API version from `/app/v6/version`. When no node answers,
/// the build of the sibling `lastdbd`, or of this CLI, and the app API version compiled in.
pub(crate) fn running_node(home: &Path) -> RunningNode {
    let sock = crate::app_sandbox::caller_is_sandboxed()
        .then(|| std::env::var_os(lastdb_api::limits::sockets::SOCKET_RULE.path_env))
        .flatten()
        .filter(|v| !v.is_empty())
        .and_then(|v| lastdb_node::profile::paths::expand_tilde_path(v).ok())
        .unwrap_or_else(|| home.join(OWNER_SOCKET_FILE_NAME));
    if let Ok(version) = Client::at(sock)
        .timeout(Duration::from_secs(2))
        .get::<AppVersionRoute>()
    {
        return RunningNode {
            build: version.build,
            source: "socket",
            app_api_version: version.app_api_version,
        };
    }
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
                    build: b.to_string(),
                    source: "lastdbd",
                    app_api_version,
                };
            }
        }
    }
    RunningNode {
        build: lastdb_node::version::build_version().to_string(),
        source: "cli",
        app_api_version,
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
