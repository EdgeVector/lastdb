//! Fetch the native files of a snapshot into the staged home, several at once.

use std::path::Path;

use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};

use super::snapshot_manifest::{self as manifest, Manifest};
use crate::log_sync::relay::RelayClient;

/// Files of a snapshot fetched at once. A small database is many small files, and one after
/// another each costs the round trips of its two requests.
const FILES_AT_ONCE: usize = 16;

/// Fetch the native files that `list` names into `data`, [`FILES_AT_ONCE`] at a time. After a
/// failure no other file starts, and the ones on the way end before this returns: the caller
/// removes `data`, and nothing may write there any more.
pub(super) async fn fetch(
    client: &RelayClient,
    database_id: &str,
    data: &Path,
    list: &Manifest,
) -> Result<(), String> {
    let mut running = FuturesUnordered::new();
    let mut fetched = Ok(());
    for file in &list.files {
        if !manifest::is_native(&file.path) {
            continue;
        }
        if running.len() == FILES_AT_ONCE {
            if let Some(result) = running.next().await {
                fetched = result;
            }
            if fetched.is_err() {
                break;
            }
        }
        running.push(
            async move {
                let dest = data.join(&file.path);
                client
                    .blob_get(database_id, &file.blob_id, file.bytes, &dest)
                    .await
            }
            .boxed(),
        );
    }
    while let Some(result) = running.next().await {
        fetched = fetched.and(result);
    }
    fetched
}
