//! A database whose birth this node did not learn yet waits, and its store is not open.
//!
//! The rule is the same for every database: its store opens once this node holds its birth.
//! A database this node made holds it from the start. One it joins (a database of this owner
//! by id, or one a link gave) learns it from the relay. While the relay cannot be reached, or
//! lets this node read no birth because the owner made no grant yet, the database is in the
//! table of the node with that cause and a request to it is refused with it. Each turn of
//! the sync loop asks again ([`open_waiting`]). When the relay gives the birth, the newest
//! snapshot of the database is installed before the store opens for the first time
//! (`personal::catch_up::join`), so the node never restarts in place for a join.

use std::io::Write as _;

use mutation_log::NodeKey;

use super::personal::{self, Asked};
use super::relay::RelayClient;
use crate::host::Host;

/// What became of a database that waited.
pub(crate) enum Waited {
    /// Its store is open, and it answers requests.
    Open,
    /// It still waits. The table holds the cause.
    Waits,
    /// Its relay requires a newer protocol. The table holds the cause.
    NeedsUpgrade,
    /// This node learned its birth, and its store did not open. The table holds the cause.
    Failed(String),
}

/// One at a time: a request that joins a database and the sync loop both come here.
static OPENING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Ask the relay for the birth of the waiting database `database_id`, and open its store when
/// the relay gives it. A request that joins a database calls it once, and the sync loop calls
/// it each turn. It does nothing for a database that does not wait.
#[inline(never)]
pub(crate) fn open_waiting<'a>(
    host: &'a Host,
    database_id: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Waited> + Send + 'a>> {
    Box::pin(open_waiting_inner(host, database_id))
}

async fn open_waiting_inner(host: &Host, database_id: &str) -> Waited {
    let _one = OPENING.lock().await;
    let Some(entry) = host.databases.waiting_entry(database_id) else {
        return match host.databases.get(database_id) {
            Some(_) => Waited::Open,
            None => Waited::Failed("its store is not open on this node".to_owned()),
        };
    };
    let owner = entry.owner_hex(NodeKey::from_bytes(host.keypair.public_key_bytes()));
    let asked = match client_of(host) {
        Ok(client) => {
            let result = Box::pin(personal::prepare_join(
                host,
                &client,
                database_id,
                &owner,
                &entry.folder,
            ))
            .await;
            if let Some(reason) = client.take_upgrade(database_id) {
                host.databases.still_waits(database_id, reason);
                return Waited::NeedsUpgrade;
            }
            result.map(|asked| (client, asked))
        }
        Err(error) => Err(error),
    };
    let (client, snapshot, birth) = match asked {
        Ok((client, Asked::Opens { snapshot, birth })) => (client, snapshot, birth),
        Ok((_, Asked::Waits(cause))) => {
            host.databases.still_waits(database_id, cause);
            return Waited::Waits;
        }
        Err(error) => {
            let cause = format!("waiting for the relay: {error}");
            host.databases.still_waits(database_id, cause);
            return Waited::Waits;
        }
    };
    // Hold the database back while its store opens, adopts any snapshot, binds its birth,
    // and pulls the initial tail from the relay so no request sees an unadopted store or a
    // pre-grant snapshot cut.
    host.databases.hold(database_id);
    let folder = entry.folder.clone();
    let installed = if snapshot {
        Box::pin(host.install_restored(entry)).await
    } else {
        Box::pin(host.install(entry)).await
    };
    if let Err(error) = installed {
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "a database this node joined did not open");
        if snapshot {
            personal::abandon_join(host, database_id, &folder);
        }
        host.databases.release(database_id);
        host.databases.fail(database_id, error.clone());
        return Waited::Failed(error);
    }
    if snapshot {
        // Adopt the snapshot, as after any catch-up. Fail closed if adoption fails so an
        // unadopted or wrong-birth snapshot never opens to live traffic, and remove the
        // unadopted store folder so a restart does not treat it as holding a birth.
        if let Err(error) = personal::start_joined(host, &client, database_id, birth).await {
            if let Some(database) = host.databases.evict_held(database_id, error.clone()) {
                let _ = database.store.shutdown().await;
                drop(database);
            }
            personal::abandon_join(host, database_id, &folder);
            return Waited::Failed(error);
        }
    } else {
        finish_non_snapshot_join(host, &client, database_id, birth).await;
    }
    host.databases.release(database_id);
    let _ = writeln!(
        std::io::stdout().lock(),
        "lastdbd: database {database_id} opens to requests"
    );
    Waited::Open
}

async fn finish_non_snapshot_join(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
    birth: Option<Box<mutation_log::SignedEntry>>,
) {
    if let Some(birth) = birth {
        if let Some(database) = host.databases.get(database_id) {
            if Box::pin(personal::cited::birth(&database.store))
                .await
                .ok()
                .flatten()
                .is_none()
            {
                let _ = Box::pin(personal::cited::keep_birth(&database.store, &birth)).await;
            }
        }
        if let Some(author) = crate::database_author::of(&host.home, database_id) {
            let _ = author.bind_birth_entry(&birth);
        }
    }
    personal::pull_joined(host, client, database_id).await;
}

fn client_of(host: &Host) -> Result<RelayClient, String> {
    let base = super::relay_base_url(&host.home).ok_or("cloud sync is not connected")?;
    RelayClient::for_host(host, &base)
}
