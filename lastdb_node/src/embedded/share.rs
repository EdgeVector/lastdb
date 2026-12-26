//! Sharing a database from the embedded node: grants, read links, received links.
//!
//! These are the desktop node's own lines, called without the socket: a grant is a
//! publisher-signed chain grant (`log_sync::chain_grant`), the read link is
//! `share_link::issue`, and a received link registers the database with
//! `owned.accept` and waits for its store to open. The grant is the access; the link
//! only carries the read key. A grant counts until its grant end. There is no revoke.
//! `remove_member` copies the newest grant with renew-until now, so renewal stops
//! and access ends at the current grant end.

use mutation_log::{Grantee, NodeKey, Role};

use super::databases::ListedDatabase;
use super::Node;
use crate::host::Host;
use crate::log_sync::chain_grant::{self, GrantRequest};
use crate::log_sync::chain_read::{self, View};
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

/// One member whose grants are still in force.
pub struct GrantMember {
    /// The member's node key, 64 lowercase hex characters.
    pub signer: String,
    pub role: String,
    /// The latest end among this member's grants of this role or stronger.
    pub until_ms: u64,
    pub period_ms: Option<u64>,
    pub renew_until_ms: Option<u64>,
}

/// Folded grants of one database. `any` is `read` while public read is in force.
pub struct ListedGrants {
    pub members: Vec<GrantMember>,
    pub any: Option<String>,
    pub any_until_ms: Option<u64>,
    pub any_period_ms: Option<u64>,
    pub any_renew_until_ms: Option<u64>,
}

impl Node {
    /// Grant `grantee_node_key` `role` (`read`, `submit` or `write`) in `database` for
    /// one period of `period_ms`, signed by this node. `grantee_node_key` is a
    /// 64-character lowercase hex node key, or `any` (public read, which only `read`
    /// can give). The grant ends one period after it is signed, and it is not renewed.
    ///
    /// For a grant that owner devices renew until it is turned off, call
    /// [`Self::grant_renewing`]. To stop renewal, call [`Self::remove_member`].
    ///
    /// # Errors
    ///
    /// The grantee, role or period is invalid, this node may not grant in the database, or
    /// the signed grant did not reach the database's log.
    pub fn grant(
        &self,
        database: &str,
        grantee_node_key: &str,
        role: &str,
        period_ms: u64,
    ) -> Result<SignedGrant, String> {
        self.sign_grant(database, grantee_node_key, role, period_ms, None)
    }

    /// Grant as [`Self::grant`], and ask owner devices to renew it while
    /// `renew_until_ms` is ahead. Public read that stays on until it is turned off
    /// uses grantee `any`, role `read`, a period, and a future renew-until.
    ///
    /// # Errors
    ///
    /// The grantee, role, period or renew-until is invalid, this node may not grant
    /// in the database, or the signed grant did not reach the database's log.
    pub fn grant_renewing(
        &self,
        database: &str,
        grantee_node_key: &str,
        role: &str,
        period_ms: u64,
        renew_until_ms: u64,
    ) -> Result<SignedGrant, String> {
        self.sign_grant(
            database,
            grantee_node_key,
            role,
            period_ms,
            Some(renew_until_ms),
        )
    }

    /// Stop renewal of `grantee`'s newest grant. Access ends at the current grant
    /// end. `grantee` is a node key or `any`.
    ///
    /// # Errors
    ///
    /// The grantee is invalid, this grantee holds no grant, this node may not grant
    /// in the database, or the signed grant did not reach the database's log.
    pub fn remove_member(&self, database: &str, grantee: &str) -> Result<SignedGrant, String> {
        let grantee = parse_grantee(grantee)?;
        self.with_host(|host| {
            let id = host
                .owned
                .id_of(database)
                .ok_or_else(|| format!("no database {database}"))?;
            let reply = self
                .runtime()
                .block_on(Box::pin(chain_grant::remove_member(host, &id, grantee)))
                .map_err(|error| error.reply().message.into_owned())?;
            crate::log_sync::note_write(&host.home, &id);
            signed_grant(reply)
        })
    }

    /// Members whose grants are in force, and public read while it is in force.
    ///
    /// # Errors
    ///
    /// The database is unknown, not enrolled, or not open.
    pub fn grants(&self, database: &str) -> Result<ListedGrants, String> {
        self.with_host(|host| {
            let id = host
                .owned
                .id_of(database)
                .ok_or_else(|| format!("no database {database}"))?;
            let reply = self
                .runtime()
                .block_on(Box::pin(chain_read::read(host, &id, View::Grants)))
                .map_err(|error| error.reply().message.into_owned())?;
            match reply {
                lastdb_api::DatabasesReply::Grants(grants) => listed_grants(grants),
                _ => Err("the grants read returned another view".into()),
            }
        })
    }

    fn sign_grant(
        &self,
        database: &str,
        grantee_node_key: &str,
        role: &str,
        period_ms: u64,
        renew_until_ms: Option<u64>,
    ) -> Result<SignedGrant, String> {
        let grantee = parse_grantee(grantee_node_key)?;
        let role = parse_role(role)?;
        if grantee == Grantee::Any && role != Role::Read {
            return Err("public access can only be read".into());
        }
        if !(MIN_PERIOD_MS..=MAX_PERIOD_MS).contains(&period_ms) {
            return Err("period_ms must be from 1 second to 366 days".into());
        }
        if renew_until_ms.is_some_and(|end| end <= chain_grant::now_ms()) {
            return Err("renew_until_ms must be in the future; remove_member stops renewal".into());
        }
        self.with_host(|host| {
            let id = host
                .owned
                .id_of(database)
                .ok_or_else(|| format!("no database {database}"))?;
            let request = GrantRequest {
                grantee,
                role,
                until_ms: None,
                period_ms,
                renew_until_ms,
            };
            let reply = self
                .runtime()
                .block_on(Box::pin(chain_grant::grant(host, &id, request)))
                .map_err(|error| error.reply().message.into_owned())?;
            crate::log_sync::note_write(&host.home, &id);
            Ok(SignedGrant {
                entry_hash: reply.entry_id,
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
            crate::share_link::issue(host, &open).map_err(|error| error.code().1.to_owned())
        })
    }

    /// Add the database a received read link names, under `name`, and wait for its
    /// store to open. Reading it needs a grant from its owner.
    ///
    /// # Errors
    ///
    /// The link is invalid, the name is refused, or the store did not open.
    pub fn accept_link(&self, link: &str, name: &str) -> Result<ListedDatabase, String> {
        let opened = crate::share_link::open(link).map_err(str::to_owned)?;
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
        .map_err(|error| error.code().1)?;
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

fn parse_grantee(text: &str) -> Result<Grantee, String> {
    if text == "any" {
        return Ok(Grantee::Any);
    }
    NodeKey::from_hex(text)
        .map(Grantee::Member)
        .map_err(|_| "grantee must be 64 lowercase hex characters or any".to_owned())
}

fn parse_role(role: &str) -> Result<Role, String> {
    match role {
        "read" => Ok(Role::Read),
        "submit" => Ok(Role::Submit),
        "write" => Ok(Role::Write),
        _ => Err("role must be read, submit, or write".into()),
    }
}

fn signed_grant(reply: lastdb_api::DatabasesGrantReply) -> Result<SignedGrant, String> {
    Ok(SignedGrant {
        entry_hash: reply.entry_id,
        role: api_role_name(reply.role)?.to_owned(),
        until_ms: reply.until_ms,
    })
}

fn listed_grants(reply: lastdb_api::DatabasesGrantsReply) -> Result<ListedGrants, String> {
    let members = reply
        .members
        .into_iter()
        .map(|member| {
            Ok(GrantMember {
                signer: member.signer,
                role: api_role_name(member.role)?.to_owned(),
                until_ms: member.until_ms,
                period_ms: member.period_ms,
                renew_until_ms: member.renew_until_ms,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(ListedGrants {
        members,
        any: reply.any.map(|_| "read".to_owned()),
        any_until_ms: reply.any_until_ms,
        any_period_ms: reply.any_period_ms,
        any_renew_until_ms: reply.any_renew_until_ms,
    })
}

fn api_role_name(role: lastdb_api::Role) -> Result<&'static str, String> {
    match role {
        lastdb_api::Role::Read => Ok("read"),
        lastdb_api::Role::Submit => Ok("submit"),
        lastdb_api::Role::Write => Ok("write"),
        lastdb_api::Role::Unknown => Err("unknown role".into()),
    }
}

const fn role_name(role: Role) -> &'static str {
    match role {
        Role::Read => "read",
        Role::Submit => "submit",
        Role::Write => "write",
    }
}
