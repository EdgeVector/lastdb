//! Which store an app request item names.
//!
//! Every call reaches the open store of the database the item names, or the
//! default one when it names none: reads, the list of changes and writes
//! alike. The store of a database keeps its own list of changes, whoever
//! signed the entries it applied. What a write becomes there (a record write, a proposal, or a
//! refusal) is what `mutation_log::admit` lets this node's key do, and is
//! decided in `write`.

use std::future::Future;
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;

use crate::exec::calling_app::active_database;
use crate::exec::reply::HostError;
use crate::host::{databases::Database, Host};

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
    host.with_database(target.id, target.store, future).await
}

/// Serve a local read and let an idle database refresh from its relay in the background.
///
/// Direct Sync looks for news of this database: ordinary app reads used to raise only the
/// relay-paced read signal, which the Direct Sync loop treats as nothing to do. A look is
/// spaced by [`crate::log_sync::direct_r2`] so a busy reader does not run turn after turn.
pub(super) async fn run_read<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    let database = open(selector, host)?;
    crate::log_sync::wake_for_refresh(&database.id);
    if database.note_read() {
        crate::log_sync::wake_for_read();
    }
    host.with_database(database.id.clone(), Arc::clone(&database.store), future)
        .await
}

/// Serve a local read of an app that is watching, and look for news from the cloud in the
/// background.
pub(super) async fn run_refresh<T>(
    selector: Option<&str>,
    host: &Host,
    future: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    crate::log_sync::wake_for_refresh(&open(selector, host)?.id);
    run_read(selector, host, future).await
}

/// The database `selector` names, by id or by name, or the default one when it names none:
/// any database of this node.
pub(in crate::exec) fn target(selector: Option<&str>, host: &Host) -> Result<Target, HostError> {
    let database = open(selector, host)?;
    Ok(Target {
        id: database.id.clone(),
        store: Arc::clone(&database.store),
    })
}

fn open(selector: Option<&str>, host: &Host) -> Result<Arc<Database>, HostError> {
    let id = selected_id(selector, host)?;
    let database = match host.databases.find(&id) {
        Some(Ok(database)) => database,
        Some(Err(unavailable)) => return Err(unavailable.into()),
        None => {
            return Err(HostError::new(
                lastdb_api::ErrorCode::Busy,
                STORE_UNAVAILABLE,
            ))
        }
    };
    crate::log_sync::note_pending(&id, &database.store);
    Ok(database)
}

/// Resolve aliases before comparing with the database of a bound app socket.
/// On a bound socket, match only `bound_id` and that single database's name so
/// probing unknown vs existing other database names always answers 403.
pub(super) fn selected_id(selector: Option<&str>, host: &Host) -> Result<String, HostError> {
    let bound = active_database();
    match (bound, selector) {
        (Some(bound_id), Some(selector)) => {
            if !crate::profile::valid_label_64(selector) {
                return Err(HostError::new(
                    lastdb_api::ErrorCode::InvalidRequest,
                    "invalid database identifier",
                ));
            }
            let matches_bound = selector == bound_id.as_ref()
                || host.owned.row_of(bound_id.as_ref()).is_some_and(|row| {
                    row.id == bound_id.as_ref() && row.name.as_deref() == Some(selector)
                });
            if !matches_bound {
                return Err(HostError::new(
                    lastdb_api::ErrorCode::PermissionDenied,
                    "this app socket is bound to another database",
                ));
            }
            Ok(bound_id.as_ref().to_owned())
        }
        (Some(bound_id), None) => Ok(bound_id.as_ref().to_owned()),
        (None, Some(selector)) => id_of(selector, host),
        (None, None) => Ok(host.owned.default_id().to_owned()),
    }
}

/// The id of the database `selector` names, from the one selector of the host.
fn id_of(selector: &str, host: &Host) -> Result<String, HostError> {
    host.database_id(selector).map_err(|none| {
        let (code, text) = none.code();
        HostError::new(code, text)
    })
}
