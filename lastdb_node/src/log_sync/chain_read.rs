//! Reads of the signed chain of a shared database: grants, owner heads, and relay URLs.
//!
//! Nothing here asks a side channel. Every answer is a view of the signed-log
//! rows the database's store keeps (`personal::cited`), for every database of this node.

use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use lastdb_api::{
    AnyRole, DatabasesGrantMember, DatabasesGrantsReply, DatabasesHead, DatabasesHeadsReply,
    DatabasesRelaysReply, DatabasesReply,
};
use mutation_log::{GrantBook, Grantee, NewestGrant};

use super::chain_error::{require_enrolled, ChainError};
use super::personal::cited;
use crate::host::{Host, NoDatabase};

/// What a read of the chain answers.
#[derive(Clone, Copy)]
pub(crate) enum View {
    /// The folded grants.
    Grants,
    /// The owner-signed device heads.
    Heads,
    /// The signed relay URLs. No entry kind carries a relay list since the `relays` kind was
    /// dropped and no row keeps one, so the list is empty.
    Relays,
    /// The first signed relay URL: never held, so not found.
    BootstrapRelay,
}

/// Convert a signed-log [`mutation_log::Role`] to the canonical [`lastdb_api::Role`].
pub(crate) fn api_role(role: mutation_log::Role) -> lastdb_api::Role {
    match role {
        mutation_log::Role::Read => lastdb_api::Role::Read,
        mutation_log::Role::Submit => lastdb_api::Role::Submit,
        mutation_log::Role::Write => lastdb_api::Role::Write,
    }
}

/// The id of the database `selector` names: any database of this node.
pub(super) fn database_id(host: &Host, selector: &str) -> Result<String, ChainError> {
    host.database_id(selector).map_err(|none| match none {
        NoDatabase::Invalid => ChainError::Invalid("invalid database identifier"),
        NoDatabase::NotRegistered => {
            ChainError::NotFound("database is not registered on this node")
        }
    })
}

/// The id and the open store of the database `selector` names. Every database keeps its
/// signed chain in its own store, so the read is the same for each.
fn store_of(host: &Host, selector: &str) -> Result<(String, Arc<FoldDB>), ChainError> {
    let id = database_id(host, selector)?;
    require_enrolled(host, &id)?;
    let store = super::open_store(host, &id).ok_or(ChainError::NotFound(
        "this database is not open on this node",
    ))?;
    Ok((id, store))
}

/// The answer of `view` for the database `selector` names.
pub(crate) async fn read(
    host: &Host,
    selector: &str,
    view: View,
    user_hash: String,
) -> Result<DatabasesReply, ChainError> {
    let (id, store) = store_of(host, selector)?;
    match view {
        View::Grants => {
            let book = cited::grant_book(&store)
                .await
                .map_err(|_| ChainError::Unconfirmed)?;
            Ok(DatabasesReply::Grants(grants(id, &book, user_hash)))
        }
        View::Heads => {
            let heads: Vec<DatabasesHead> = cited::heads(&store)
                .await
                .map_err(|_| ChainError::Unconfirmed)?
                .iter()
                .map(|head| DatabasesHead {
                    device_id: head.stream.to_string(),
                    writer_seq: head.seq,
                    entry_hash: head.entry_id.to_hex(),
                })
                .collect();
            Ok(DatabasesReply::Heads(DatabasesHeadsReply {
                ok: true,
                user_hash,
                database_id: id,
                heads,
            }))
        }
        View::Relays => Ok(DatabasesReply::Relays(DatabasesRelaysReply {
            next_cursor: None,
            ok: true,
            user_hash,
            database_id: id,
            urls: Vec::new(),
        })),
        View::BootstrapRelay => Err(ChainError::NotFound(
            "no signed relays entry is held for this database",
        )),
    }
}

/// `{database_id, members, any?, any_until_ms?, entry_hash?, writer_seq?}` from the folded
/// grants. Each member has its strongest role in force now and `until_ms`, the
/// latest end among its grants of that role or stronger, plus `period_ms` and
/// `renew_until_ms` from its newest grant. A grant's fields carry the names the
/// signed entry and the grant call give them.
fn grants(database_id: String, book: &GrantBook, user_hash: String) -> DatabasesGrantsReply {
    let now = crate::log_sync::chain_grant::now_ms();
    let folded = book.state();
    let newest = book.newest();
    let members: Vec<DatabasesGrantMember> = folded
        .members_at(now)
        .map(|(key, role)| {
            let (period_ms, renew_until_ms) = renewal_fields(&newest, Grantee::Member(key));
            DatabasesGrantMember {
                node_key: key.to_hex(),
                role: api_role(role),
                until_ms: folded.end_of(&key, role).unwrap_or(0),
                period_ms,
                renew_until_ms,
            }
        })
        .collect();
    let (any, any_until_ms, any_period_ms, any_renew_until_ms) =
        if folded.any_role_at(now).is_some() {
            let (period_ms, renew_until_ms) = renewal_fields(&newest, Grantee::Any);
            (
                Some(AnyRole::Read),
                folded.any_end(),
                period_ms,
                renew_until_ms,
            )
        } else {
            (None, None, None, None)
        };
    let tip = book.latest();
    DatabasesGrantsReply {
        next_cursor: None,
        ok: true,
        user_hash,
        database_id,
        members,
        any,
        any_until_ms,
        any_period_ms,
        any_renew_until_ms,
        entry_hash: tip.map(|tip| tip.entry_id.to_hex()),
        writer_seq: tip.map(|tip| tip.seq),
    }
}

/// `period_ms` and `renew_until_ms` of `grantee`'s newest grant.
fn renewal_fields(newest: &[NewestGrant], grantee: Grantee) -> (Option<u64>, Option<u64>) {
    newest
        .iter()
        .find(|grant| grant.body.grantee == grantee)
        .map_or((None, None), |grant| {
            (Some(grant.period_ms()), grant.body.renew_until_ms)
        })
}
