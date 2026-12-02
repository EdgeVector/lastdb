//! Owned database creation, catalog listing, and open-link accept.

use serde_json::{json, Value};

use super::*;
use crate::host::owned::{self, Entry, OwnedError, ReadKey};
use crate::log_sync::Waited;

/// The one value of `sharingMode` that a create still reads, and that a row still reports.
const WHOLE_DATABASE: &str = "whole_database";
pub(super) const ACCEPT_PATH: &str = "/api/databases/accept";
const BODY_LIMIT: usize = 4 * 1024;

pub(super) async fn create(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let Some(body) = decode::<CreateBody>(req, BODY_LIMIT) else {
        return error_response(400, create_decode_message(req), ctx);
    };
    // `sharingMode` is read for the one release in which an installed People still sends it.
    // It means nothing: every database is made the same way. Any other value is refused.
    if !matches!(body.sharing_mode.as_deref(), None | Some(WHOLE_DATABASE)) {
        return error_response(400, "invalid database sharing mode", ctx);
    }
    if let Err(error) = owned::validate_create(&body.name) {
        return fail(error, ctx);
    }
    let source = match create_source(req, &body) {
        Ok(source) => source,
        Err(message) => return error_response(400, message, ctx),
    };
    let creating = host.owned.lock_creating().await;
    let created = host
        .owned
        .create(
            &creating,
            host,
            owned::CreateArgs {
                name: &body.name,
                source,
            },
            |id, seed, keyed_salt| {
                let owner = host.keypair.public_key_bytes();
                crate::log_sync::birth::mint(&host.home, id, owner, seed, keyed_salt)
            },
        )
        .await;
    match created {
        Ok(entry) => {
            // A database this device joins opens once the relay gives its birth. Until then
            // it waits, and the reply names it as any registered database.
            if let Waited::Failed(error) = crate::log_sync::open_waiting(host, &entry.id).await {
                return error_response(503, &format!("the database did not open: {error}"), ctx);
            }
            crate::log_sync::wake_loop();
            let database = describe_entry(host, &entry).await;
            json_ok(&envelope(&json!({ "database": database }), &ctx.user_id))
        }
        Err(error) => fail(error, ctx),
    }
}

/// Where a create takes its database id from. A create may name a retry key in
/// `Idempotency-Key`: the node derives the database and its birth from it, so a retry returns
/// the same database. It may instead name the `databaseId` of a database another device of this
/// owner created, to join it; that device has no birth material and takes the birth from the relay.
fn create_source(req: &UdsRequest, body: &CreateBody) -> Result<owned::Source, &'static str> {
    match (req.header("Idempotency-Key"), body.database_id.as_deref()) {
        (None, None) => Ok(owned::Source::Fresh),
        (Some(_), Some(_)) => Err("a join by databaseId takes no Idempotency-Key"),
        (Some(key), None) if valid_create_key(key) => Ok(owned::Source::Keyed(key.to_owned())),
        (Some(_), None) => Err("the Idempotency-Key of a create is 1 to 128 visible ASCII bytes"),
        (None, Some(id)) if mutation_log::DatabaseId::from_hex(id).is_ok() => {
            Ok(owned::Source::Join(id.to_owned()))
        }
        (None, Some(_)) => Err("databaseId is a 64-hex database id"),
    }
}

fn valid_create_key(key: &str) -> bool {
    (1..=crate::database_birth::MAX_CREATE_KEY).contains(&key.len())
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(super) async fn list(ctx: &AccessContext, host: &Host) -> UdsResponse {
    let mut databases = Vec::new();
    for entry in &host.owned.rows() {
        databases.push(describe_entry(host, entry).await);
    }
    json_ok(&envelope(&json!({ "databases": databases }), &ctx.user_id))
}

async fn describe_entry(host: &Host, entry: &Entry) -> Value {
    let value = match &entry.read_key {
        ReadKey::Derived => row(entry),
        ReadKey::Given { owner, .. } => received_row(host, entry, owner).await,
    };
    described(host, &entry.id, value).await
}

/// Add to the row of a database what every database answers the same way: whether a call
/// that names no database reaches it (`default`), what `admit` lets this node's key do in
/// it now (`may`), and the role its grants give this node (`role`). A database whose store
/// is not open yet has no `may`.
async fn described(host: &Host, id: &str, mut value: Value) -> Value {
    let default = id == host.owned.default_id();
    value["default"] = json!(default);
    transitional_sharing_members(&mut value, default);
    let Some(database) = host.databases.get(id) else {
        return value;
    };
    if let Ok((held, role)) = Box::pin(crate::log_sync::held(host, id, &database.store)).await {
        value["may"] = json!(held);
        if let Some(role) = role {
            value["role"] = json!(role);
        }
    }
    value
}

/// The members `sharingMode` and `spec` of a row, for the one release in which an installed People
/// still reads them. They are fixed by the row alone: the node keeps no sharing spec, and whether
/// it may make a link of a database is decided by the grants. Every database other than the
/// default one reports a whole-database share. The next release removes both members.
fn transitional_sharing_members(row: &mut Value, default: bool) {
    if default {
        row["sharingMode"] = Value::Null;
        row["spec"] = Value::Null;
    } else {
        row["sharingMode"] = json!(WHOLE_DATABASE);
        row["spec"] = json!({ "name": "whole-database", "version": 1 });
    }
}

pub(super) async fn accept(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    if req.body.len() > 4096 {
        return error_response(400, "invalid link", ctx);
    }
    let Ok(body) = serde_json::from_slice::<LinkAccept>(&req.body) else {
        return error_response(400, "invalid link", ctx);
    };
    let Ok(opened) = crate::share_link::open(&body.link) else {
        return error_response(400, "invalid link", ctx);
    };
    if opened.database_id() == host.owned.default_id() {
        return error_response(403, crate::share_link::PERSONAL_NEVER_SHARED, ctx);
    }
    let creating = host.owned.lock_creating().await;
    match host
        .owned
        .accept(&creating, host, &body.link, &opened, body.name.as_deref())
    {
        Ok(entry) => {
            if let Waited::Failed(error) = crate::log_sync::open_waiting(host, &entry.id).await {
                tracing::warn!(
                    target: "lastdbd::boot",
                    id = %entry.id,
                    %error,
                    "a received database did not open"
                );
                return fail(OwnedError::Unavailable, ctx);
            }
            crate::log_sync::wake_loop();
            let database = describe_entry(host, &entry).await;
            json_ok(&envelope(&json!({ "database": database }), &ctx.user_id))
        }
        Err(error) => fail(error, ctx),
    }
}

fn row(entry: &Entry) -> Value {
    json!({
        "id": entry.id,
        "name": entry.name,
        "state": "ready",
    })
}

async fn received_row(host: &Host, entry: &Entry, owner: &str) -> Value {
    let ready = Box::pin(crate::log_sync::holds_birth(host, &entry.id)).await;
    json!({
        "id": entry.id,
        "publisher": owner,
        "name": entry.name,
        "state": if ready { "ready" } else { "restoring" },
        "publish": crate::log_sync::publish_row(&entry.id, true),
    })
}

fn fail(error: OwnedError, ctx: &AccessContext) -> UdsResponse {
    render(Err(error.into()), ctx)
}

fn decode<T: serde::de::DeserializeOwned>(req: &UdsRequest, limit: usize) -> Option<T> {
    if req.body.len() > limit {
        return None;
    }
    serde_json::from_slice(&req.body).ok()
}

fn create_decode_message(req: &UdsRequest) -> &'static str {
    let Ok(value) = serde_json::from_slice::<Value>(&req.body) else {
        return "invalid database name";
    };
    if value.get("kind").is_some() {
        "unknown field kind"
    } else if value.get("spec").is_some() {
        "unknown field spec"
    } else {
        "invalid database name"
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    name: String,
    /// Read and ignored, for the one release in which an installed People still sends it.
    #[serde(default, rename = "sharingMode")]
    sharing_mode: Option<String>,
    /// Join a database another device of this owner created.
    #[serde(default, rename = "databaseId")]
    database_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkAccept {
    link: String,
    name: Option<String>,
}
