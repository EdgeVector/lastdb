//! Reads of the signed chain of a shared database: grants, publisher heads, and relay URLs.
//!
//! Nothing here asks a side channel. Every answer is a view of the signed-log
//! rows the database's store keeps (`personal::cited`), for every database of this node.

use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use mutation_log::{GrantBook, Grantee, NewestGrant};
use serde_json::{json, Value};

use super::chain_error::{require_enrolled, ChainError};
use super::personal::cited;
use crate::host::{Host, NoDatabase};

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

/// The id of the database `selector` names: any database of this node.
pub(super) fn database_id(host: &Host, selector: &str) -> Result<String, ChainError> {
    host.database_id(selector).map_err(|none| match none {
        NoDatabase::Invalid => ChainError::Invalid("invalid database identifier"),
        NoDatabase::NotRegistered => {
            ChainError::NotFound("database is not registered on this node")
        }
        NoDatabase::RegistryUnavailable => ChainError::Unconfirmed,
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
pub(crate) async fn read(host: &Host, selector: &str, view: View) -> Result<Value, ChainError> {
    let (id, store) = store_of(host, selector)?;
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
