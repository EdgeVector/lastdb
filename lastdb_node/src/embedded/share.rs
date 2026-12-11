//! Sharing a database from the embedded node: grants, read links, received links.
//!
//! These are the desktop node's own lines, called without the socket: a grant is a
//! publisher-signed chain grant (`log_sync::chain_grant`), the read link is
//! `share_link::issue`, and a received link registers the database with
//! `owned.accept` and waits for its store to open. The grant is the access; the link
//! only carries the read key. A grant counts until its grant end. There is no revoke.

use mutation_log::{Grantee, NodeKey, Role};

use super::databases::ListedDatabase;
use super::Node;
use crate::host::Host;
use crate::log_sync::chain_grant::{self, GrantRequest};
use crate::log_sync::{CloudState, Waited};

/// The longest grant period a request may name, as the app API allows: 366 days.
const MAX_PERIOD_MS: u64 = 366 * 24 * 60 * 60 * 1000;
const MIN_PERIOD_MS: u64 = 1000;

/// A grant this node signed.
pub struct SignedGrant {
    /// The grant entry, lowercase hex.
    pub entry_hash: String,
    pub role: String,
    /// When access ends, milliseconds since the epoch.
    pub until_ms: u64,
}

impl Node {
    /// Grant `grantee_node_key` `role` (`read`, `submit` or `write`) in `database` for
    /// one period of `period_ms`, signed by this node. The grant ends one period after
    /// it is signed, and it is not renewed.
    ///
    /// # Errors
    ///
    /// The key, role or period is invalid, this node may not grant in the database, or
    /// the signed grant did not reach the database's log.
    pub fn grant(
        &self,
        database: &str,
        grantee_node_key: &str,
        role: &str,
        period_ms: u64,
    ) -> Result<SignedGrant, String> {
        let grantee = NodeKey::from_hex(grantee_node_key)
            .map_err(|_| "a node key is 64 lowercase hex characters".to_owned())?;
        let role = match role {
            "read" => Role::Read,
            "submit" => Role::Submit,
            "write" => Role::Write,
            _ => return Err("role must be read, submit, or write".into()),
        };
        if !(MIN_PERIOD_MS..=MAX_PERIOD_MS).contains(&period_ms) {
            return Err("period_ms must be from 1 second to 366 days".into());
        }
        self.with_host(|host| {
            let id = host
                .owned
                .id_of(database)
                .ok_or_else(|| format!("no database {database}"))?;
            let request = GrantRequest {
                grantee: Grantee::Member(grantee),
                role,
                until_ms: None,
                period_ms,
                renew_until_ms: None,
            };
            let reply = self
                .runtime()
                .block_on(Box::pin(chain_grant::grant(
                    host,
                    &id,
                    request,
                    host.user_hash.clone(),
                )))
                .map_err(|error| error.reply().message.to_owned())?;
            crate::log_sync::note_write(&host.home, &id);
            Ok(SignedGrant {
                entry_hash: reply.entry_hash,
                role: role_name(role).to_owned(),
                until_ms: reply.until_ms,
            })
        })
    }

    /// The read link of `database`: what a member needs, with a grant, to read it.
    ///
    /// # Errors
    ///
    /// This node may not share the database, or has no relay to share it through.
    pub fn share_link(&self, database: &str) -> Result<String, String> {
        self.with_host(|host| {
            let id = host
                .owned
                .id_of(database)
                .ok_or_else(|| format!("no database {database}"))?;
            let open = host
                .databases
                .get(&id)
                .ok_or_else(|| format!("database {id} is not open"))?;
            let may_not = "this node's key may not share this database".to_owned();
            let author = crate::database_author::of(&host.home, &id);
            if author
                .as_ref()
                .is_some_and(|author| !author.writes_directly())
            {
                return Err(may_not);
            }
            if author.is_none()
                && !matches!(open.keys, crate::host::databases::KeySource::SeedAndId)
            {
                return Err(may_not);
            }
            if matches!(
                crate::log_sync::wait_for_enrollment(host, &id),
                CloudState::NoAccount
            ) {
                return Err("this node has no relay to share through".into());
            }
            crate::share_link::issue(host, &open).map_err(|error| error.status().1.to_owned())
        })
    }

    /// Add the database a received read link names, under `name`, and wait for its
    /// store to open. Reading it needs a grant from its owner.
    ///
    /// # Errors
    ///
    /// The link is invalid, the name is refused, or the store did not open.
    pub fn accept_link(&self, link: &str, name: &str) -> Result<ListedDatabase, String> {
        let opened = crate::share_link::open(link).map_err(|_| "invalid link".to_owned())?;
        self.with_host(|host| self.runtime().block_on(accept(host, link, &opened, name)))
    }

    /// The role this node holds in `database` now, or none.
    ///
    /// # Errors
    ///
    /// The database is not open.
    pub fn role(&self, database: &str) -> Result<Option<String>, String> {
        self.with_host(|host| {
            let id = host
                .owned
                .id_of(database)
                .ok_or_else(|| format!("no database {database}"))?;
            let open = host
                .databases
                .get(&id)
                .ok_or_else(|| format!("database {id} is not open"))?;
            let held =
                self.runtime()
                    .block_on(Box::pin(crate::log_sync::held(host, &id, &open.store)))?;
            Ok(held.1.map(|role| role_name(role).to_owned()))
        })
    }
}

async fn accept(
    host: &Host,
    link: &str,
    opened: &crate::share_link::OpenedLink,
    name: &str,
) -> Result<ListedDatabase, String> {
    let creating = host.owned.lock_creating().await;
    let entry = host
        .owned
        .accept(&creating, host, link, opened, Some(name))
        .map_err(|error| error.status().1.to_owned())?;
    drop(creating);
    match crate::log_sync::open_waiting(host, &entry.id).await {
        Waited::Open | Waited::Waits => {}
        Waited::NeedsUpgrade => return Err("the relay needs a newer LastDB".into()),
        Waited::Failed(error) => {
            return Err(format!("the received database did not open: {error}"))
        }
    }
    crate::log_sync::wake_retry_now();
    Ok(ListedDatabase {
        id: entry.id,
        name: entry.name.unwrap_or_default(),
    })
}

const fn role_name(role: Role) -> &'static str {
    match role {
        Role::Read => "read",
        Role::Submit => "submit",
        Role::Write => "write",
    }
}
