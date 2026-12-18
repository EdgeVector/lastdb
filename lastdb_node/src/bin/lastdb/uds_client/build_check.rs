//! The `lastdb` CLI and its daemon are one build: they agree on `API_VERSION`.
//!
//! Before the first owner route on a socket, the client reads the owner version route once and
//! compares `api_version` with its own. A difference is the typed `version_mismatch` that
//! names both builds, so the caller does not see a reply that fails to decode or a daemon
//! that looks unreachable. A version reply that this build cannot read is the same refusal;
//! it cannot name the other build.
//!
//! The owner build check skips health, version and app routes. Apps check
//! `APP_API_VERSION` separately through the app version route.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use lastdb_api::route::{HealthRoute, Surface, VersionRoute};
use lastdb_api::{Error, ErrorCode, Route};

use super::Client;

/// The sockets whose daemon this process found to be its own build.
static SAME_BUILD: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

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

/// Refuse route `R` when the daemon on the client's socket is another build. A daemon that
/// does not answer the version route is left to the call itself, which reports why.
pub(super) fn check<R: Route>(client: &Client) -> Result<(), Error> {
    let unchecked = client.any_build
        || !matches!(R::INFO.surface, Surface::Owner)
        || R::PATH == VersionRoute::PATH
        || R::PATH == HealthRoute::PATH;
    if unchecked {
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
