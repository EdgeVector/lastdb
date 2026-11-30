//! Which store a `/v1` item names.
//!
//! Every call reaches the open store of the database the item names, or the
//! default one when it names none: reads, alternate-key calls, the list of
//! changes and writes alike. The store of a database keeps its own list of
//! changes and runs its own alternate-key follower, whoever signed the entries
//! it applied. What a write becomes there (a record write, a proposal, or a
//! refusal) is what `mutation_log::admit` lets this node's key do, and is
//! decided in `write`.

use std::future::Future;
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;

use super::bad;
use crate::exec::reply::HostError;
use crate::host::Host;
use crate::lastdb_uds::uds_router::valid_selector;
use crate::registered_share;
use crate::share_cache::ShareCacheError;

const NOT_REGISTERED: &str = "database is not registered on this node";
const STORE_UNAVAILABLE: &str = "database store is unavailable";
const REGISTRY_UNAVAILABLE: &str = "database registry is unavailable";

/// The database a call names: its id and its open store.
pub(in crate::exec) struct Target {
    pub(in crate::exec) id: String,
    pub(in crate::exec) store: Arc<FoldDB>,
}

/// Run `future` on the store of the database `selector` names.
pub(super) async fn run_in<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    let target = target(selector, host)?;
    host.with_records(target.store, future).await
}

/// The database `selector` names, by id or by name, or the default one when it names none:
/// any database of this node.
pub(in crate::exec) fn target(selector: Option<&str>, host: &Host) -> Result<Target, HostError> {
    let id = match selector {
        // A request that names no database reaches the default one, as one that names its id.
        None => host.owned.default_id().to_owned(),
        Some(selector) => id_of(selector, host)?,
    };
    let store = match host.databases.find(&id) {
        Some(Ok(database)) => Arc::clone(&database.store),
        Some(Err(unavailable)) => return Err(unavailable.into()),
        None => return Err(HostError::new(503, STORE_UNAVAILABLE)),
    };
    crate::log_sync::note_pending(&id, &store);
    Ok(Target { id, store })
}

/// The id of the database `selector` names. The node keeps two lists of names until the
/// layout on disk is one (`docs/designs/one-database-type.md`, step 8); both are read here,
/// and the answer is an id of the one table of open databases.
fn id_of(selector: &str, host: &Host) -> Result<String, HostError> {
    if !valid_selector(selector) {
        return Err(bad("invalid database identifier"));
    }
    if let Some(id) = host.owned.id_of(selector) {
        return Ok(id);
    }
    match registered_share::resolve(&host.home, selector) {
        Ok(Some(share)) if share.signed_log => Ok(share.id.as_str().to_owned()),
        Ok(_) => Err(HostError::new(404, NOT_REGISTERED)),
        Err(ShareCacheError::Invalid("database name")) => Err(bad("invalid database identifier")),
        Err(_) => Err(HostError::new(503, REGISTRY_UNAVAILABLE)),
    }
}
