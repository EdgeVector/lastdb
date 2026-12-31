//! The steps of a move to Direct Sync that the daemon's loop and an embedded node share.
//!
//! The move is one atomic write of the transport marker. The next start runs Direct Sync,
//! whose first upload publishes the local databases.

use std::sync::Arc;

use zeroize::Zeroizing;

use crate::host::cloud_sync::is_payment_refusal;
use crate::host::databases::Database;
use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;
use crate::log_sync::{direct_r2, personal};

/// Why the last relay turn of a database did not finish.
pub(crate) struct Unfinished {
    pub(crate) why: String,
    /// The relay refused for good, or asks for a plan: waiting does not change that.
    /// The daemon waits on every failure, so only an embedded node reads it.
    #[cfg_attr(not(feature = "embedded"), allow(dead_code))]
    pub(crate) for_good: bool,
}

/// What a move needs so that no data is lost: no other device of this account publishes
/// already, and every database this node owns is open for sync.
pub(crate) async fn ready(host: &Host) -> Result<(), String> {
    // A second device of an account cannot join what another one published.
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let taken = direct_r2::auto::has_restore_inventory(&seed).await?;
    host.cloud_sync.set_move_refused(taken);
    if taken {
        return Err("another device of this account already publishes with Direct Sync".into());
    }
    owned_all_open(host)
}

/// The last relay turn of `database`, then one more read. `Ok` when the relay holds every
/// write the node had, and the node holds every entry the relay had, or when the relay no
/// longer serves the old sync at all.
pub(in crate::log_sync) async fn finish(
    host: &Arc<Host>,
    database: &Database,
    client_of: impl FnOnce(&str) -> Result<Arc<RelayClient>, String>,
) -> Result<(), Unfinished> {
    let passing = |why| Unfinished {
        why,
        for_good: false,
    };
    let id = database.id.as_str();
    // A public Direct Sync share reads from Direct Sync already.
    if !host.databases.is_serving(database) || direct_r2::public::drives(host, id) {
        return Ok(());
    }
    let given = matches!(
        host.owned.row_of(id).as_ref().map(|row| &row.read_key),
        Some(ReadKey::Given { .. })
    );
    let Some(base) = crate::log_sync::database_relay_url_by_id(host, id) else {
        return if given {
            Ok(())
        } else {
            Err(passing(format!(
                "database {id} has no relay to finish with"
            )))
        };
    };
    let client = client_of(&base).map_err(passing)?;
    let Err(error) = personal::drain(host, &client, database).await else {
        return Ok(());
    };
    // The relay retired the routes of the old sync. No later turn can end there, so the home
    // moves with what it holds. Its first upload publishes that, with the unsent writes.
    if client.take_upgrade(id).is_some() {
        tracing::warn!(target: "lastdbd::log_sync", %id, "the relay retired the old sync; the home moves without a last turn");
        return Ok(());
    }
    let refused = client.take_permanent(id).is_some();
    // Another owner refuses this node for good: waiting changes nothing. The store and
    // its unsent writes stay.
    if given && refused {
        tracing::warn!(target: "lastdbd::log_sync", %id, %error, "a received database could not finish on the relay");
        return Ok(());
    }
    Err(Unfinished {
        for_good: refused || is_payment_refusal(&error),
        why: format!("database {id}: {error}"),
    })
}

/// [`finish`] every database for an embedded node. A relay that refuses for good does not
/// hold the move back: the first Direct Sync upload publishes the local database, with the
/// writes the relay never took. A failure that can pass does, so that nothing another member
/// wrote is left behind.
#[cfg(feature = "embedded")]
pub(crate) async fn last_relay_turns(host: &Arc<Host>) -> Result<(), String> {
    for database in host.databases.all() {
        let client_of = |base: &str| RelayClient::for_host(host, base).map(Arc::new);
        match finish(host, &database, client_of).await {
            Ok(()) => {}
            Err(unfinished) if unfinished.for_good => {
                tracing::warn!(target: "lastdbd::log_sync", why = %unfinished.why, "the relay refuses; the home moves without this turn");
            }
            Err(unfinished) => return Err(unfinished.why),
        }
    }
    Ok(())
}

/// Write the transport marker, unless the node is about to stop.
pub(crate) fn commit(host: &Host) -> Result<(), String> {
    let _admitted = crate::prepare_stop::admit().ok_or("the node is about to stop")?;
    direct_r2::commit_move(host)
}

/// Every database this node owns is open and captures its writes: the first upload of each
/// one publishes what its store holds.
fn owned_all_open(host: &Host) -> Result<(), String> {
    for row in &host.owned.rows() {
        if !matches!(row.read_key, ReadKey::Derived) {
            continue;
        }
        let open = host.databases.find(&row.id).and_then(Result::ok);
        if !open.is_some_and(|database| {
            host.databases.is_serving(&database)
                && database.store.db_ops().native_runtime().captures_accepted()
        }) {
            return Err(format!("database {} is not open for sync", row.id));
        }
    }
    Ok(())
}
