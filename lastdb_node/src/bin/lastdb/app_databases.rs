//! Call `POST /app/v5/x/databases` over an external per-app capability socket.

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::app_sandbox;
use crate::uds_client::{describe, Client};
use lastdb_api::route::DatabasesRoute;
use lastdb_api::{DatabasesReply, DatabasesRequest};

fn nonempty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
}

/// External capability socket from `LASTDB_SOCKET_PATH` when it points outside `home`.
pub(crate) fn external_socket(home: &Path) -> Option<PathBuf> {
    let socket = std::env::var_os(lastdb_api::limits::sockets::SOCKET_RULE.path_env)
        .filter(|val| !val.is_empty())
        .map(lastdb_node::profile::paths::expand_tilde_path)
        .and_then(Result::ok)?;
    app_sandbox::is_external_socket(home, &socket).then_some(socket)
}

/// Send one `POST /app/v5/x/databases` action as the calling app (`LASTDB_APP`), if any.
/// The reply is the reply type of that action.
pub(crate) fn post_databases(
    socket: &Path,
    body: &DatabasesRequest,
    timeout: Duration,
) -> Result<DatabasesReply, String> {
    let mut client = Client::at(socket).timeout(timeout);
    if let Some(app) = nonempty_env("LASTDB_APP").or_else(|| nonempty_env("LASTDB_APP_ID")) {
        client = client.header(lastdb_api::limits::headers::X_LASTDB_APP, app);
    }
    client
        .call::<DatabasesRoute>(body)
        .map_err(|error| {
            format!(
                "POST {}: {}",
                <DatabasesRoute as lastdb_api::Route>::PATH,
                describe(&error)
            )
        })
}
