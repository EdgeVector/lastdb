//! Which store a `/v1` item names.
//!
//! A read reaches the open store of the database the item names. A write
//! reaches it too, with its id: what the write becomes there (a record write, a
//! proposal, or a refusal) is what `mutation_log::admit` lets this node's key do,
//! and is decided in `write`. `changes` and `alternate-keys` do not open a
//! received database.

use std::future::Future;
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;

use super::bad;
use crate::exec::reply::HostError;
use crate::host::Host;
use crate::lastdb_uds::uds_router::valid_selector;
use crate::registered_share::{self, RegisteredShare};
use crate::share_cache::ShareCacheError;

const NOT_REGISTERED: &str = "database is not registered on this node";
const CHANGES_UNSERVED: &str = "a received database is not served by /v1/x/changes";
const ALTERNATE_KEYS_UNSERVED: &str = "a received database is not served by /v1/x/alternate-keys";
const STORE_UNAVAILABLE: &str = "database store is unavailable";
const REGISTRY_UNAVAILABLE: &str = "database registry is unavailable";
enum Place {
    /// A database of this node's registry, or the default one when the request names none.
    Open(Arc<FoldDB>),
    Received(RegisteredShare),
}

enum OnReceived {
    Read,
    RefuseChanges,
    RefuseAlternateKeys,
}

pub(super) async fn read_in<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    dispatch(selector, host, OnReceived::Read, future).await
}

/// The database a write names: its id and its open store.
pub(in crate::exec) struct Target {
    pub(in crate::exec) id: String,
    pub(in crate::exec) store: Arc<FoldDB>,
}

/// The database `selector` names for a write, or the default one when it names none: any
/// database of this node, whichever registry lists it.
pub(in crate::exec) fn write_target(
    selector: Option<&str>,
    host: &Host,
) -> Result<Target, HostError> {
    match place(selector, host)? {
        Place::Open(store) => {
            let id = selector
                .and_then(|selector| host.owned.id_of(selector))
                .unwrap_or_else(|| host.owned.default_id().to_owned());
            Ok(Target { id, store })
        }
        Place::Received(share) => {
            let id = share.id.as_str().to_owned();
            let store = received_store(host, &share)?;
            Ok(Target { id, store })
        }
    }
}

/// The store of `/v1/x/alternate-keys`. A received database has no follower
/// of its own writes, so it is refused like `changes`.
pub(super) async fn alternate_keys_in<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    dispatch(selector, host, OnReceived::RefuseAlternateKeys, future).await
}

pub(super) async fn changes_in<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    dispatch(selector, host, OnReceived::RefuseChanges, future).await
}

async fn dispatch<T>(
    selector: Option<&str>,
    host: &Host,
    received: OnReceived,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    match place(selector, host)? {
        Place::Open(store) => host.with_records(store, future).await,
        Place::Received(share) => match received {
            OnReceived::Read => read_received(host, &share, future).await,
            OnReceived::RefuseChanges => Err(HostError::new(404, CHANGES_UNSERVED)),
            OnReceived::RefuseAlternateKeys => Err(HostError::new(404, ALTERNATE_KEYS_UNSERVED)),
        },
    }
}

fn place(selector: Option<&str>, host: &Host) -> Result<Place, HostError> {
    // A request that names no database reaches the default one, as one that names its id.
    let Some(selector) = selector else {
        return Ok(Place::Open(host.default_store()?));
    };
    if !valid_selector(selector) {
        return Err(bad("invalid database identifier"));
    }
    if let Some(store) = host.registry_store(selector)? {
        return Ok(Place::Open(store));
    }
    received(host, selector)
}

fn received(host: &Host, selector: &str) -> Result<Place, HostError> {
    match registered_share::resolve(&host.home, selector) {
        Ok(Some(share)) if share.signed_log => Ok(Place::Received(share)),
        Ok(_) => Err(HostError::new(404, NOT_REGISTERED)),
        Err(ShareCacheError::Invalid("database name")) => Err(bad("invalid database identifier")),
        Err(_) => Err(HostError::new(503, REGISTRY_UNAVAILABLE)),
    }
}

async fn read_received<T>(
    host: &Host,
    share: &RegisteredShare,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    let store = received_store(host, share)?;
    host.with_records(store, future).await
}

/// The open store of the received database `share`.
fn received_store(host: &Host, share: &RegisteredShare) -> Result<Arc<FoldDB>, HostError> {
    let store = match host.databases.find(share.id.as_str()) {
        Some(Ok(database)) => Arc::clone(&database.store),
        Some(Err(unavailable)) => return Err(unavailable.into()),
        None => return Err(HostError::new(503, STORE_UNAVAILABLE)),
    };
    crate::log_sync::note_receiver(share.id.as_str(), &store);
    Ok(store)
}
