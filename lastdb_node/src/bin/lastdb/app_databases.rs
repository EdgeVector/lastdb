//! Call `POST /v1/x/databases` over an external per-app capability socket.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;

use crate::app_sandbox;
use crate::uds_client::{self, PostOutcome};

fn nonempty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
}

/// External capability socket from `LASTDB_SOCKET_PATH` when it points outside `home`.
pub(crate) fn external_socket(home: &Path) -> Option<PathBuf> {
    let socket = std::env::var_os("LASTDB_SOCKET_PATH")
        .filter(|val| !val.is_empty())
        .map(lastdb_node::profile::paths::expand_tilde_path)
        .and_then(Result::ok)?;
    app_sandbox::is_external_socket(home, &socket).then_some(socket)
}

pub(crate) fn app_headers() -> Result<String, String> {
    let caller = nonempty_env("LASTDB_APP").or_else(|| nonempty_env("LASTDB_APP_ID"));
    match caller {
        Some(app) => {
            if app.contains(['\r', '\n']) {
                return Err("invalid app id".into());
            }
            Ok(format!(
                "{}: {app}\r\nContent-Type: application/json\r\n",
                lastdb_api::limits::headers::X_LASTDB_APP
            ))
        }
        None => Ok("Content-Type: application/json\r\n".to_owned()),
    }
}

pub(crate) fn post_databases(
    socket: &Path,
    body: &Value,
    timeout: Duration,
    label: &str,
) -> Result<Value, String> {
    let extra_headers = app_headers()?;
    match uds_client::post_json_outcome_with_headers(
        socket,
        lastdb_api::limits::routes::V1_X_DATABASES,
        body,
        &extra_headers,
        timeout,
        label,
    ) {
        PostOutcome::Ok(bytes) => {
            serde_json::from_slice(&bytes).map_err(|error| format!("invalid {label} JSON: {error}"))
        }
        PostOutcome::Status { message, .. }
        | PostOutcome::Unavailable(message)
        | PostOutcome::Failed(message) => Err(message),
    }
}
