//! Grants and read links.

use lastdb_ffi::{Node, SignedGrant};
use serde_json::{json, Value};

use crate::request::{failed, value, Answer, Request};

pub(crate) fn run(node: &Node, op: &str, req: &Request) -> Answer {
    Some(match op {
        // `grantee` is a 64-hex node key, or "any" for public read (role must be "read").
        "grant" => grant(node, req),
        // Public read that stays on until `remove_member`.
        "grant_renewing" => grant_renewing(node, req),
        "remove_member" => remove_member(node, req),
        "grants" => grants(node, req),
        "share_link" => req
            .text("database")
            .and_then(|database| value(node.share_link(&database))),
        "accept_link" => accept_link(node, req),
        "database_role" => req.text("database").and_then(|database| {
            node.database_role(&database)
                .map(|role| json!(role))
                .map_err(failed)
        }),
        _ => return None,
    })
}

fn signed(grant: SignedGrant) -> Value {
    json!({ "entry_hash": grant.entry_hash, "role": grant.role, "until_ms": grant.until_ms })
}

fn grant(node: &Node, req: &Request) -> Result<Value, String> {
    node.grant(
        &req.text("database")?,
        &req.text("grantee")?,
        &req.text("role")?,
        req.number_or_zero("period_ms"),
    )
    .map(signed)
    .map_err(failed)
}

fn grant_renewing(node: &Node, req: &Request) -> Result<Value, String> {
    node.grant_renewing(
        &req.text("database")?,
        &req.text("grantee")?,
        &req.text("role")?,
        req.number_or_zero("period_ms"),
        req.number("renew_until_ms")?,
    )
    .map(signed)
    .map_err(failed)
}

fn remove_member(node: &Node, req: &Request) -> Result<Value, String> {
    node.remove_member(&req.text("database")?, &req.text("grantee")?)
        .map(signed)
        .map_err(failed)
}

fn grants(node: &Node, req: &Request) -> Result<Value, String> {
    let listed = node.grants(&req.text("database")?).map_err(failed)?;
    let members: Vec<Value> = listed
        .members
        .into_iter()
        .map(|member| {
            json!({
                "signer": member.signer,
                "role": member.role,
                "until_ms": member.until_ms,
                "period_ms": member.period_ms,
                "renew_until_ms": member.renew_until_ms,
            })
        })
        .collect();
    Ok(json!({
        "members": members,
        "any": listed.any,
        "any_until_ms": listed.any_until_ms,
        "any_period_ms": listed.any_period_ms,
        "any_renew_until_ms": listed.any_renew_until_ms,
    }))
}

fn accept_link(node: &Node, req: &Request) -> Result<Value, String> {
    node.accept_link(&req.text("link")?, &req.text("name")?)
        .map(|database| json!({ "id": database.id, "name": database.name }))
        .map_err(failed)
}
