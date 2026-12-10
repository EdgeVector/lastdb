//! `lastdb backup snapshot --erase-old-backup`: the first snapshot of a home copied with
//! `lastdb home` erases the old home's copy on the relay first (`database.reset`).
//!
//! The request is a snapshot request like any other (`snapshot-request`), and
//! `snapshot-erase` holds its nonce while it may erase. Only the first snapshot erases; a home
//! that already published one refuses the request and erases nothing.

use std::path::Path;

use super::engine::list_streams;
use super::snapshot_state::{file_of, SNAPSHOT};
use super::Ctx;
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, StreamHead};
use crate::profile::private_fs as disk;

const FILE: &str = disk_format::layout::LOG_SYNC_SNAPSHOT_ERASE_FILE;

/// An erase of the relay copy is for the first snapshot of a copied home only.
const NOT_FIRST: &str = "--erase-old-backup applies only to the first snapshot of a copied home; this home already published one, so nothing was erased";

/// Ask for the first snapshot of a copied home, which erases what the relay holds of the
/// database first. Returns the database id and the nonce of the request.
pub(crate) fn request(host: &Host, selector: Option<&str>) -> Result<(String, String), String> {
    let (database_id, nonce) = SNAPSHOT.ask(host, selector)?;
    disk::write_private(&file_of(&host.home, &database_id, FILE), nonce.as_bytes())
        .map_err(|_| "cannot save the erase request".to_owned())?;
    Ok((database_id, nonce))
}

/// True when the snapshot request `nonce` asked to erase the relay copy first.
pub(super) fn asked(home: &Path, database_id: &str, nonce: Option<&str>) -> bool {
    let Some(nonce) = nonce else {
        return false;
    };
    disk::read_limited(&file_of(home, database_id, FILE), 64)
        .ok()
        .flatten()
        .is_some_and(|held| held == nonce.as_bytes())
}

/// Forget an erase request: it ran, failed, or a request without it replaced it.
pub(super) fn clear(home: &Path, database_id: &str) {
    let _ = disk::remove_private(&file_of(home, database_id, FILE));
}

/// The snapshot request that waits, for a later (not first) snapshot. A request that asked to
/// erase fails there, and `None` says so: the turn takes no snapshot for it.
pub(super) fn later_request(home: &Path, database_id: &str) -> Option<Option<String>> {
    let request = SNAPSHOT.waiting(home, database_id);
    let Some(nonce) = request
        .as_deref()
        .filter(|n| asked(home, database_id, Some(n)))
    else {
        return Some(request);
    };
    clear(home, database_id);
    SNAPSHOT.fail(home, database_id, nonce, NOT_FIRST);
    None
}

/// The streams on the relay for the first snapshot. When the request `request` asked to erase,
/// the publisher first erases what the relay holds of the database (the request is spent
/// whatever the answer), and the listing after it is the one returned.
pub(super) async fn listed_after(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    request: Option<&str>,
) -> Result<Vec<StreamHead>, String> {
    let streams = list_streams(ctx, client).await?.unwrap_or_default();
    if !asked(&ctx.host.home, &ctx.database_id, request) {
        return Ok(streams);
    }
    clear(&ctx.host.home, &ctx.database_id);
    client
        .reset(&ctx.database_id, &ctx.publisher_hex, &streams)
        .await?;
    // The copied home's start may have found the old streams behind and left a mark.
    super::catch_up::forget_behind_after_reset(ctx.host, &ctx.database_id)?;
    Ok(list_streams(ctx, client).await?.unwrap_or_default())
}
