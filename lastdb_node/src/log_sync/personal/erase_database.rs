//! `lastdb home copy --erase-old-backup`: this node erases the relay copy of one of its own
//! non-default databases once the data has been copied to another home.
//!
//! The copy gets a new database id, so nothing else holds this database's key. The node signs
//! the same `database.reset` that `lastdb cloud snapshot --erase-old-backup` sends for the
//! default database, then stops syncing the database so no turn uploads it again. A database
//! with members is refused: they read the relay copy.

use std::sync::Arc;

use mutation_log::Operation;

use super::engine::{list_streams, turn_lock};
use super::{cited, database::held_creation, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

const DEFAULT: &str = "the default database is erased with `lastdb cloud snapshot --erase-old-backup` on the new home; name another database";
const SHARED: &str = "the database has members who read this relay copy; it was not erased";

/// Erase what the relay holds of the owned database `selector` names. The database stops
/// syncing on this node until the node restarts. Returns the database id.
pub(crate) async fn erase_copy(host: &Host, selector: Option<&str>) -> Result<String, String> {
    let id = match selector {
        Some(name) if name != "personal" => host
            .database_id(name)
            .map_err(|none| none.code().1.to_owned())?,
        _ => return Err(DEFAULT.into()),
    };
    if id == host.owned.default_id() {
        return Err(DEFAULT.into());
    }
    let database = host
        .databases
        .get(&id)
        .ok_or("the database is not open on this node")?;
    let base = crate::log_sync::database_relay_url_by_id(host, &id)
        .ok_or("no relay is configured for this database")?;
    let creation = held_creation(host, &database)
        .await?
        .ok_or("this node holds no creation of the database")?;
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, creation)?),
    };
    if !ctx.may(Operation::DepositSegment) {
        return Err("this node does not own the database; it cannot erase its relay copy".into());
    }
    if !cited::grant_book(&ctx.store).await?.newest().is_empty() {
        return Err(SHARED.into());
    }
    // No turn may upload the database again while or after it is erased.
    host.databases.hold(&id);
    let lock = turn_lock(&host.home, &id);
    let _turn = lock.lock().await;
    let client = RelayClient::for_host(host, &base)?;
    let erased: Result<(), String> = async {
        let streams = list_streams(&ctx, &client).await?.unwrap_or_default();
        if streams.is_empty() {
            return Ok(());
        }
        client
            .reset(&id, &ctx.owner_hex, &streams)
            .await
            .map_err(String::from)
    }
    .await;
    if let Err(error) = erased {
        // Nothing was erased for good: the database syncs as before.
        host.databases.release(&id);
        return Err(error);
    }
    Ok(id)
}
