//! Reads of the signed chain of a shared database: grants, publisher heads, and relay URLs.
//!
//! Nothing here asks a side channel. Every answer is a view of the signed-log
//! rows the database's store keeps (`personal::cited`): the store of a database
//! this node owns, or the replica of one it received.

use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use mutation_log::{GrantBook, Grantee, NewestGrant};
use serde_json::{json, Value};

use super::chain_error::{require_enrolled, ChainError};
use super::personal::cited;
use crate::host::owned::{self, Entry};
use crate::host::Host;

/// What a read of the chain answers.
#[derive(Clone, Copy)]
pub(crate) enum View {
    /// The folded grants.
    Grants,
    /// The publisher-signed device heads.
    Heads,
    /// The signed relay URLs.
    Relays,
    /// The first signed relay URL.
    BootstrapRelay,
}

/// The owned shareable database a selector names.
pub(super) fn owned_database(host: &Host, selector: &str) -> Result<Entry, ChainError> {
    owned::find_shareable_database(&host.home, selector).map_err(|message| match message.as_str() {
        "database registry is unavailable" => ChainError::Unconfirmed,
        "invalid database selector" => ChainError::Invalid("invalid database identifier"),
        "database is not registered on this node" => {
            ChainError::NotFound("database is not registered on this node")
        }
        _ => ChainError::Forbidden("database is not shareable"),
    })
}

/// The id and store of an owned database, or the replica of a received one.
async fn store_of(host: &Host, selector: &str) -> Result<(String, Arc<FoldDB>), ChainError> {
    match owned_database(host, selector) {
        Ok(entry) => {
            require_enrolled(host, &entry.id)?;
            let store = super::store_for(host, &entry.id).ok_or(ChainError::NotFound(
                "this database is not open on this node",
            ))?;
            Ok((entry.id, store))
        }
        Err(ChainError::NotFound(_)) => {
            let share = received(host, selector)?;
            require_enrolled(host, share.id.as_str())?;
            let store = crate::registered_share::receiver_store(host, &share.id)
                .await
                .map_err(|_| ChainError::NotFound("no signed chain is held for this database"))?;
            Ok((share.id.as_str().to_owned(), store))
        }
        Err(error) => Err(error),
    }
}

fn received(
    host: &Host,
    selector: &str,
) -> Result<crate::registered_share::RegisteredShare, ChainError> {
    match crate::registered_share::resolve(&host.home, selector) {
        Ok(Some(share)) if share.signed_log => Ok(share),
        _ => Err(ChainError::NotFound(
            "database is not registered on this node",
        )),
    }
}

/// The answer of `view` for the database `selector` names.
pub(crate) async fn read(host: &Host, selector: &str, view: View) -> Result<Value, ChainError> {
    let (id, store) = store_of(host, selector).await?;
    match view {
        View::Grants => {
            let book = cited::grant_book(&store)
                .await
                .map_err(|_| ChainError::Unconfirmed)?;
            Ok(grants(&id, &book))
        }
        View::Heads => {
            let heads: Vec<Value> = cited::heads(&store)
                .await
                .map_err(|_| ChainError::Unconfirmed)?
                .iter()
                .map(|head| {
                    json!({
                        "deviceId": head.device_id.to_string(),
                        "writerSeq": head.writer_seq,
                        "entryHash": head.entry_hash.to_hex(),
                    })
                })
                .collect();
            Ok(json!({ "databaseId": id, "heads": heads }))
        }
        View::Relays | View::BootstrapRelay => {
            let urls: Vec<String> = cited::relays(&store)
                .await
                .map_err(|_| ChainError::Unconfirmed)?
                .into_iter()
                .map(|relay| relay.url)
                .collect();
            if matches!(view, View::Relays) {
                return Ok(json!({ "databaseId": id, "urls": urls }));
            }
            let url = urls.first().ok_or(ChainError::NotFound(
                "no signed relays entry is held for this database",
            ))?;
            Ok(json!({ "databaseId": id, "url": url }))
        }
    }
}

/// `{databaseId, members, any?, any_until_ms?, entryHash?, writerSeq?}` from the folded
/// grants. Each member has its strongest role in force now and `until_ms`, the
/// latest end among its grants of that role or stronger, plus `period_ms` and
/// `renew_until_ms` from its newest grant. A grant's fields carry the names the
/// signed entry and the grant call give them.
fn grants(id: &str, book: &GrantBook) -> Value {
    let now = crate::log_sync::chain_grant::now_ms();
    let folded = book.state();
    let newest = book.newest();
    let members: Vec<Value> = folded
        .members_at(now)
        .map(|(key, role)| {
            let mut member = json!({ "nodeKey": key.to_hex(), "role": role });
            if let Some(end) = folded.end_of(&key, role) {
                member["until_ms"] = json!(end);
            }
            renewal_fields(&mut member, &newest, Grantee::Member(key));
            member
        })
        .collect();
    let mut out = json!({ "databaseId": id, "members": members });
    if let Some(role) = folded.any_role_at(now) {
        out["any"] = json!(role);
        out["any_until_ms"] = json!(folded.any_end());
        if let Some(grant) = newest.iter().find(|n| n.body.grantee == Grantee::Any) {
            out["any_period_ms"] = json!(grant.period_ms());
            if let Some(renew) = grant.body.renew_until_ms {
                out["any_renew_until_ms"] = json!(renew);
            }
        }
    }
    if let Some(tip) = book.latest() {
        out["entryHash"] = json!(tip.entry_hash.to_hex());
        out["writerSeq"] = json!(tip.writer_seq);
    }
    out
}

/// `period_ms` and `renew_until_ms` of `grantee`'s newest grant.
fn renewal_fields(member: &mut Value, newest: &[NewestGrant], grantee: Grantee) {
    if let Some(grant) = newest.iter().find(|grant| grant.body.grantee == grantee) {
        member["period_ms"] = json!(grant.period_ms());
        if let Some(renew) = grant.body.renew_until_ms {
            member["renew_until_ms"] = json!(renew);
        }
    }
}
