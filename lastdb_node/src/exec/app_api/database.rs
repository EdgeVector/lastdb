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

use crate::exec::reply::HostError;
use crate::host::Host;

const STORE_UNAVAILABLE: &str = "database store is unavailable";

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

/// The id of the database `selector` names, from the one selector of the host.
fn id_of(selector: &str, host: &Host) -> Result<String, HostError> {
    host.database_id(selector).map_err(|none| {
        let (status, text) = none.status();
        HostError::new(status, text)
    })
}
