//! Interface discovery before the first call on a socket.
//!
//! The `lastdb` CLI and its daemon agree on `API_VERSION` for owner routes, and on
//! `APP_API_VERSION` for app routes (`lastdb read`, `lastdb write` and app-socket helpers).
//! Before the first owner route on a socket, the client reads the owner version route once and
//! compares `api_version` with its own; before the first app route on a socket, it reads the app
//! version route once and compares `app_api_version` with its own. A difference is the typed
//! `version_mismatch` that names both sides, before the caller's request can reach an
//! incompatible node. A version reply that this build cannot read is the same refusal.
//!
//! Health and the two version discovery routes are not checked themselves, and explicit
//! cross-build callers (`any_build`: the home copy and the upgrade steps) carry their own
//! handoff check.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use lastdb_api::route::{AppVersionRoute, HealthRoute, Surface, VersionRoute};
use lastdb_api::{Error, ErrorCode, Route};

use super::Client;

/// The sockets whose daemon this process found to speak its `API_VERSION`.
static SAME_BUILD: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

/// The sockets whose daemon this process found to speak its `APP_API_VERSION`.
static SAME_APP_API: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

impl Client {
    /// Talk to a daemon of any build. For the commands that work across two builds: the
    /// home copy and the upgrade steps, which carry their own handoff check.
    #[must_use]
    pub(crate) fn any_build(mut self) -> Self {
        self.any_build = true;
        self
    }

    /// Talk to a migration source that advertises app API < 5: send the alias form of every
    /// route path, with the old app-route namespace for the app routes.
    #[must_use]
    pub(crate) fn legacy_app_routes(mut self, current: &str, legacy: &str) -> Self {
        self.legacy_app_routes = Some((current.to_owned(), legacy.to_owned()));
        self
    }

    /// Talk to a daemon whose owner API predates the `database` member of the schema and
    /// store routes (owner API 1): it names a database in the path,
    /// `<owner prefix>/databases/{database}/<route>`. Only the home copy, which reads a
    /// released build, sends that form; the request then carries no `database` member.
    #[must_use]
    pub(crate) fn previous_database_path(mut self, database: &str) -> Self {
        self.previous_database = Some(database.to_owned());
        self
    }

    /// The path of owner route `R` with the database segment of [`Self::previous_database_path`].
    pub(super) fn previous_database_route<R: Route>(&self, path: String) -> String {
        let (Some(database), Surface::Owner) = (&self.previous_database, R::INFO.surface) else {
            return path;
        };
        match path.strip_prefix(lastdb_api::OWNER_PREFIX) {
            Some(rest) => format!(
                "{}/databases/{}{rest}",
                lastdb_api::OWNER_PREFIX,
                super::percent_encode(database)
            ),
            None => path,
        }
    }

    /// The pre-v5 app namespace of the explicit home migration client, for an alias path.
    pub(super) fn legacy_path<R: Route>(&self, path: String) -> String {
        if let (Some((current, legacy)), Surface::App) = (&self.legacy_app_routes, R::INFO.surface)
        {
            if let Some(rest) = path.strip_prefix(current.as_str()) {
                return format!("{legacy}{rest}");
            }
        }
        path
    }
}

/// Refuse route `R` when the daemon on the client's socket serves an incompatible interface.
pub(super) fn check<R: Route>(client: &Client) -> Result<(), Error> {
    if client.any_build {
        return Ok(());
    }
    match R::INFO.surface {
        Surface::Owner => check_owner::<R>(client),
        Surface::App => check_app::<R>(client),
    }
}

/// Refuse owner route `R` when the daemon on the client's socket speaks another `API_VERSION`.
/// A daemon that does not answer the owner version route is left to the call itself.
fn check_owner<R: Route>(client: &Client) -> Result<(), Error> {
    if R::PATH == VersionRoute::PATH || R::PATH == HealthRoute::PATH {
        return Ok(());
    }
    let same = SAME_BUILD.get_or_init(Mutex::default);
    if same
        .lock()
        .is_ok_and(|sockets| sockets.contains(&client.socket))
    {
        return Ok(());
    }
    // The version route is not checked itself, so this call does not come back here.
    let daemon = match client.get::<VersionRoute>() {
        Ok(version) if version.api_version == lastdb_api::API_VERSION => {
            if let Ok(mut sockets) = same.lock() {
                sockets.insert(client.socket.clone());
            }
            return Ok(());
        }
        Ok(version) => format!(
            "build {} (owner API {})",
            version.build, version.api_version
        ),
        // The daemon answered with a version reply this build cannot read.
        Err(error) if error.message.contains(super::NOT_THE_CONTRACT) => {
            String::from("another build (its version reply is not this build's contract)")
        }
        // A daemon released before route paths carried their version serves no route under
        // this build's owner prefix.
        Err(error)
            if error.code == ErrorCode::NotFound
                && error.message == lastdb_node::lastdb_uds::UNKNOWN_ROUTE =>
        {
            format!(
                "another build (it serves no {} route)",
                lastdb_api::OWNER_PREFIX
            )
        }
        Err(_) => return Ok(()),
    };
    Err(Error::new(
        ErrorCode::VersionMismatch,
        format!(
            "this lastdb is build {} (owner API {}) and the daemon at {} is {daemon}. The CLI and the daemon are one build: run the lastdb that is next to that daemon (<home>/current/lastdb), or restart the service so that it runs this build",
            lastdb_node::version::build_version(),
            lastdb_api::API_VERSION,
            client.socket.display(),
        ),
    ))
}

/// Refuse app route `R` before sending it unless the daemon on the client's socket confirms
/// this build's `APP_API_VERSION` on the app version route.
fn check_app<R: Route>(client: &Client) -> Result<(), Error> {
    if R::PATH == AppVersionRoute::PATH {
        return Ok(());
    }
    let same = SAME_APP_API.get_or_init(Mutex::default);
    if same
        .lock()
        .is_ok_and(|sockets| sockets.contains(&client.socket))
    {
        return Ok(());
    }
    // The app version route is not checked itself, so this call does not come back here.
    let daemon = match client.get::<AppVersionRoute>() {
        Ok(version) if version.app_api_version == lastdb_api::APP_API_VERSION => {
            if let Ok(mut sockets) = same.lock() {
                sockets.insert(client.socket.clone());
            }
            return Ok(());
        }
        Ok(version) => format!(
            "build {} (app API {})",
            version.build, version.app_api_version
        ),
        // Bound app sockets already return a typed version mismatch when the grant's app API differs.
        Err(error) if error.code == ErrorCode::VersionMismatch => return Err(error),
        // The daemon answered with an app version reply this build cannot read.
        Err(error) if error.message.contains(super::NOT_THE_CONTRACT) => {
            String::from("another build (its app version reply is not this build's contract)")
        }
        // A daemon on another app API serves no route under this build's app prefix
        // (`no route has this path` on the owner socket, or `the app socket serves only the app API`).
        Err(error) if error.code == ErrorCode::NotFound => {
            format!(
                "another build (it serves no {} route)",
                lastdb_api::APP_PREFIX
            )
        }
        Err(error) => return Err(error),
    };
    Err(Error::new(
        ErrorCode::VersionMismatch,
        format!(
            "this lastdb is build {} (app API {}) and the daemon at {} is {daemon}: run a lastdb that matches that daemon (<home>/current/lastdb), or upgrade/restart the service so both speak app API {}",
            lastdb_node::version::build_version(),
            lastdb_api::APP_API_VERSION,
            client.socket.display(),
            lastdb_api::APP_API_VERSION,
        ),
    ))
}

/// The refusal of a daemon of another build, read only for its message.
#[derive(serde::Deserialize)]
struct OlderRefusal {
    error: OlderRefusalError,
}

#[derive(serde::Deserialize)]
struct OlderRefusalError {
    message: String,
}

/// Known discovery refusal from another build's error envelope (before `ErrorEnvelope` had `kind`).
pub(super) fn older_refusal(status: u16, payload: &[u8]) -> Option<Error> {
    let refusal = serde_json::from_slice::<OlderRefusal>(payload).ok()?;
    match (status, refusal.error.message.as_str()) {
        (404, msg @ (lastdb_node::lastdb_uds::UNKNOWN_ROUTE | super::APP_SOCKET_ONLY_APP_API)) => {
            Some(Error::new(ErrorCode::NotFound, msg))
        }
        (403, super::probe::APP_SOCKET_NEEDS_REGISTERED_APP) => Some(Error::new(
            ErrorCode::PermissionDenied,
            super::probe::APP_SOCKET_NEEDS_REGISTERED_APP,
        )),
        _ => None,
    }
}
