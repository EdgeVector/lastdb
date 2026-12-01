//! Owned database creation, spec binding, catalog listing, and open-link accept.

use serde_json::{json, Value};

use super::*;
use crate::host::owned::{self, Entry, OwnedError, ReadKey};
use crate::log_sync::Waited;
use crate::profile::PublicationSpec;

pub(super) const SPEC_PATH: &str = "/api/databases/spec";
pub(super) const ACCEPT_PATH: &str = "/api/databases/accept";
const BODY_LIMIT: usize = 4 * 1024;

pub(super) async fn create(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let Some(body) = decode::<CreateBody>(req, BODY_LIMIT) else {
        return error_response(400, create_decode_message(req), ctx);
    };
    // Shareable databases are whole-database only. A filtered or app catalog
    // `spec` on create is refused.
    if body.spec.is_some() {
        return error_response(400, "invalid database sharing mode", ctx);
    }
    let spec = match body.sharing_mode.as_deref() {
        Some("whole_database") => {
            let binding = database_policy::SpecBinding::whole_database();
            Some(PublicationSpec {
                name: binding.name().to_owned(),
                version: binding.version(),
            })
        }
        None => None,
        _ => return error_response(400, "invalid database sharing mode", ctx),
    };
    if let Err(error) = owned::validate_create(&body.name, spec.as_ref()) {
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
                spec,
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

/// Where a create takes its database id from. A whole-database create may name
/// a retry key in `Idempotency-Key`: the node derives the database and its birth
/// from it, so a retry returns the same database. It may instead name the
/// `databaseId` of a database another device of this owner created, to join it;
/// that device has no birth material and takes the birth from the relay.
fn create_source(req: &UdsRequest, body: &CreateBody) -> Result<owned::Source, &'static str> {
    let whole = body.sharing_mode.as_deref() == Some("whole_database");
    match (req.header("Idempotency-Key"), body.database_id.as_deref()) {
        (None, None) => Ok(owned::Source::Fresh),
        (Some(_), Some(_)) => Err("a join by databaseId takes no Idempotency-Key"),
        (Some(_), None) if !whole => {
            Err("an Idempotency-Key is allowed on a whole-database create")
        }
        (Some(key), None) if valid_create_key(key) => Ok(owned::Source::Keyed(key.to_owned())),
        (Some(_), None) => Err("the Idempotency-Key of a create is 1 to 128 visible ASCII bytes"),
        (None, Some(_)) if !whole => Err("databaseId is allowed on a whole-database create"),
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

pub(super) async fn bind(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let Some(body) = decode::<BindBody>(req, BODY_LIMIT) else {
        return error_response(400, "invalid spec binding", ctx);
    };
    // Clearing a binding is still allowed. Attaching a filtered or app catalog
    // is not: create with `sharingMode: whole_database` instead.
    if body.spec.is_some() {
        return error_response(400, "filtered share specs are not supported", ctx);
    }
    match host.owned.bind_spec(&host.home, &body.id, body.spec) {
        Ok(entry) => {
            let database = describe_entry(host, &entry).await;
            json_ok(&envelope(&json!({ "database": database }), &ctx.user_id))
        }
        Err(error) => fail(error, ctx),
    }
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
    value["default"] = json!(id == host.owned.default_id());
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
        "spec": entry.spec,
        "state": "ready",
        "sharingMode": entry.spec.as_ref().filter(|spec| {
            database_policy::SpecBinding::is_whole_database_name(&spec.name) && spec.version == 1
        }).map(|_| "whole_database"),
    })
}

async fn received_row(host: &Host, entry: &Entry, owner: &str) -> Value {
    let ready = Box::pin(crate::log_sync::holds_birth(host, &entry.id)).await;
    let mut value = json!({
        "id": entry.id,
        "publisher": owner,
        "name": entry.name,
        "spec": entry.spec,
        "state": if ready { "ready" } else { "restoring" },
        "publish": crate::log_sync::publish_row(&entry.id, true),
    });
    if entry
        .spec
        .as_ref()
        .is_some_and(PublicationSpec::whole_database)
    {
        value["sharingMode"] = json!("whole_database");
    }
    value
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
    if value.get("spec").is_some_and(|spec| !spec.is_null()) {
        "invalid database sharing mode"
    } else if value.get("kind").is_some() {
        "unknown field kind"
    } else {
        "invalid database name"
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    name: String,
    /// Present only so a filtered create is refused with a clear message.
    #[serde(default)]
    spec: Option<PublicationSpec>,
    #[serde(default, rename = "sharingMode")]
    sharing_mode: Option<String>,
    /// Join a whole database another device of this owner created.
    #[serde(default, rename = "databaseId")]
    database_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindBody {
    id: String,
    spec: Option<PublicationSpec>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkAccept {
    link: String,
    name: Option<String>,
}
