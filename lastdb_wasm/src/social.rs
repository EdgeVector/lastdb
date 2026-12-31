//! The mailbox, the relay registration and the page's two signatures.

use lastdb_ffi::Node;
use serde_json::{json, Value};

use crate::request::{done, failed, hex_text, value, Answer, Request};

pub(crate) fn run(node: &Node, op: &str, req: &Request) -> Answer {
    Some(match op {
        // Register this node's key with the relay it was opened against. Once.
        "connect_dev" => done(node.connect_dev()),
        // The same on whichever LastDB Cloud relay it was opened against, DEV or production.
        "connect_cloud" => done(node.connect_cloud()),
        "mailbox_identity" => node
            .mailbox_identity()
            .map(|id| json!({ "node_key": id.node_key, "encryption_key": id.encryption_key }))
            .map_err(failed),
        "contact_address" => req
            .text("contact")
            .and_then(|contact| value(node.contact_address(&contact, req.number_or_zero("slot")))),
        "mailbox_seal" => seal(node, req),
        "mailbox_open" => open(node, req),
        "mailbox_put" => req
            .hex("object")
            .and_then(|object| done(node.mailbox_put(object))),
        "mailbox_get" => get(node, req),
        "mailbox_register_voucher" => register_voucher(node, req),
        "mailbox_put_with_voucher" => put_with_voucher(node, req),
        "sign_bytes" => req
            .hex("message")
            .and_then(|statement| value(node.sign_publication(&statement))),
        "live_ask" => member_question(node, req),
        _ => return None,
    })
}

fn seal(node: &Node, req: &Request) -> Result<Value, String> {
    let sealed = node
        .mailbox_seal(
            &req.text("app")?,
            &req.text("purpose")?,
            &req.json_text("payload"),
            &req.text("recipient")?,
            &req.text("address")?,
        )
        .map_err(failed)?;
    Ok(json!(hex_text(&sealed)))
}

fn open(node: &Node, req: &Request) -> Result<Value, String> {
    let opened = node
        .mailbox_open(&req.text("app")?, req.hex("object")?)
        .map_err(failed)?;
    let payload: Value = serde_json::from_str(&opened.payload_json).unwrap_or(Value::Null);
    Ok(json!({
        "signer": opened.signer,
        "purpose": opened.purpose,
        "payload": payload,
        "address": opened.address,
    }))
}

fn get(node: &Node, req: &Request) -> Result<Value, String> {
    let found = node.mailbox_get(&req.text("address")?).map_err(failed)?;
    Ok(found.map_or(Value::Null, |bytes| json!(hex_text(&bytes))))
}

/// A paid sender lets one object through for someone with no account of their own.
fn register_voucher(node: &Node, req: &Request) -> Result<Value, String> {
    done(node.mailbox_register_voucher(
        &req.text("address")?,
        &req.text("voucher")?,
        req.number("ends_at_ms")?,
    ))
}

fn put_with_voucher(node: &Node, req: &Request) -> Result<Value, String> {
    done(node.mailbox_put_with_voucher(req.hex("object")?, &req.text("voucher")?))
}

/// One signed question about one database, for a live room to put to the relay: is this key
/// a member?
fn member_question(node: &Node, req: &Request) -> Result<Value, String> {
    let (database, nonce) = (req.text("database")?, req.text("nonce")?);
    let issued_at = req.number("issued_at")?;
    let asked = node
        .sign_member_question(&database, &nonce, issued_at)
        .map_err(failed)?;
    Ok(json!({
        "signer": asked.signer,
        "database": database,
        "issued_at": issued_at,
        "nonce": nonce,
        "path": asked.path,
        "body": asked.body,
        "signature": asked.signature,
    }))
}
