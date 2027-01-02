//! `lastdb read` and `lastdb write`: one contract request to `ReadRoute` or `WriteRoute`
//! after `Client` checks the daemon's `APP_API_VERSION` on the resolved socket, with the
//! contract reply printed as is.

use crate::uds_client::{describe, print_pretty_json, resolve_client_home_and_socket, Client};
use lastdb_api::read::ReadRequest;
use lastdb_api::route::{ReadRoute, WriteRoute};
use lastdb_api::write::WriteRequest;
use serde::de::DeserializeOwned;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Send one `ReadRequest` and print the `ReadReply`. Item errors are part of the reply.
pub(crate) fn read(data_dir: Option<PathBuf>, request: Option<&Path>) -> Result<(), String> {
    let request: ReadRequest = load(request, "ReadRequest")?;
    let reply = client(data_dir)?
        .call::<ReadRoute>(&request)
        .map_err(|error| {
            format!(
                "{}: {}",
                <ReadRoute as lastdb_api::Route>::PATH,
                describe(&error)
            )
        })?;
    print_pretty_json(&reply);
    Ok(())
}

#[cfg(feature = "direct-r2-dev")]
pub(crate) fn restored(data_dir: Option<PathBuf>, request: Option<&Path>) -> Result<(), String> {
    let home = data_dir.ok_or("restored reads require an explicit --data-dir")?;
    let query: ReadRequest = load(request, "ReadRequest")?;
    let reply = std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            crate::block_on(
                "restored read",
                lastdb_node::exec::restored_read::read(&home, query),
            )
        })
        .map_err(|_| "cannot start restored read")?
        .join()
        .map_err(|_| "restored read stopped")??;
    print_pretty_json(&reply);
    Ok(())
}

/// Send one `WriteRequest` and print the `WriteReply`: applied, or pending as a proposal.
pub(crate) fn write(data_dir: Option<PathBuf>, request: Option<&Path>) -> Result<(), String> {
    let request: WriteRequest = load(request, "WriteRequest")?;
    // A write waits for its flush; give the node its whole handler time and a margin.
    let timeout =
        lastdb_node::lastdb_uds::handler_timeout().saturating_add(Duration::from_secs(20));
    let reply = client(data_dir)?
        .timeout(timeout)
        .call::<WriteRoute>(&request)
        .map_err(|error| {
            format!(
                "{}: {}",
                <WriteRoute as lastdb_api::Route>::PATH,
                describe(&error)
            )
        })?;
    print_pretty_json(&reply);
    Ok(())
}

fn client(data_dir: Option<PathBuf>) -> Result<Client, String> {
    let (_, socket) = resolve_client_home_and_socket(data_dir)?;
    Ok(Client::at(socket))
}

/// The request from an absolute file path, or from stdin when the path is absent or `-`.
fn load<T: DeserializeOwned>(path: Option<&Path>, kind: &str) -> Result<T, String> {
    let text = match path.filter(|path| *path != Path::new("-")) {
        None => {
            let mut text = String::new();
            std::io::stdin()
                .lock()
                .read_to_string(&mut text)
                .map_err(|error| format!("read {kind} from stdin: {error}"))?;
            text
        }
        Some(path) if !path.is_absolute() => {
            return Err(format!(
                "the {kind} path must be absolute: {}",
                path.display()
            ));
        }
        Some(path) => std::fs::read_to_string(path)
            .map_err(|error| format!("read {}: {error}", path.display()))?,
    };
    serde_json::from_str(&text).map_err(|error| format!("invalid {kind}: {error}"))
}
