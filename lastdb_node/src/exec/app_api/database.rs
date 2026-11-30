//! Which store a `/v1` item names.
//!
//! An owned database and the personal database behave as before. A received
//! database is readable once its signed log has materialized into the
//! receiver store. Only the publisher signs changes that count: a member
//! changes it by a proposal on the submissions route (or by the change call,
//! which proposes), and `/v1/write` is refused with 403 whatever its role.
//! `changes` does not open a received database.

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
const READ_ONLY: &str = "a received database is read only";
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
    Write,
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

pub(super) async fn write_in<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    dispatch(selector, host, OnReceived::Write, future).await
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
            OnReceived::Write => Err(HostError::new(403, READ_ONLY)),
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
    let store = match host.databases.find(share.id.as_str()) {
        Some(Ok(database)) => Arc::clone(&database.store),
        Some(Err(unavailable)) => return Err(unavailable.into()),
        None => return Err(HostError::new(503, STORE_UNAVAILABLE)),
    };
    crate::log_sync::note_receiver(share.id.as_str(), &store);
    host.with_records(store, future).await
}
