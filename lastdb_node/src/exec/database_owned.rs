//! Owned database creation, spec binding, catalog listing, and open-link accept.

use serde_json::{json, Value};

use super::*;
use crate::host::owned::{self, Entry, OwnedError};
use crate::log_sync::Waited;
use crate::profile::PublicationSpec;
use crate::registered_share::{self, RegisteredShare};

pub(super) const SPEC_PATH: &str = "/api/databases/spec";
pub(super) const ACCEPT_PATH: &str = "/api/databases/accept";
const BODY_LIMIT: usize = 4 * 1024;

pub(super) async fn create(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let Some(body) = decode::<CreateBody>(req, BODY_LIMIT) else {
        return error_response(400, create_decode_message(req), ctx);
    };
    // A create makes one kind of database. The local-only kind is removed.
    if !matches!(body.kind.as_deref(), None | Some("shareable")) {
        return error_response(400, "invalid database access policy", ctx);
    }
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
    let Ok(_share_registry) = crate::share_link::lock_existing_registry(&host.home) else {
        return error_response(503, "database registry is unavailable", ctx);
    };
    let joined = match &source {
        owned::Source::Join(id) => Some(id.as_str()),
        _ => None,
    };
    let reserved_ids = match share_conflict(host, &body.name, joined, ctx) {
        Ok(ids) => ids,
        Err(response) => return response,
    };
    let created = host
        .owned
        .create(
            &creating,
            host,
            owned::CreateArgs {
                name: &body.name,
                spec,
                source,
                reserved_ids: &reserved_ids,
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
            let database = described(host, &entry.id, row(&entry)).await;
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
            let database = described(host, &entry.id, row(&entry)).await;
            json_ok(&envelope(&json!({ "database": database }), &ctx.user_id))
        }
        Err(error) => fail(error, ctx),
    }
}

pub(super) async fn list(ctx: &AccessContext, host: &Host) -> UdsResponse {
    render(listed(host).await, ctx)
}

async fn listed(host: &Host) -> Result<Value, HostError> {
    let shares = registered_share::list(&host.home)
        .map_err(|_| HostError::new(503, "database registry is unavailable"))?;
    let mut databases = Vec::new();
    for entry in &host.owned.rows() {
        databases.push(described(host, &entry.id, row(entry)).await);
    }
    for share in &shares {
        databases.push(shared_database(host, share).await);
    }
    Ok(json!({ "databases": databases }))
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
    let _creating = host.owned.lock_creating().await;
    let registered = match host
        .owned
        .claims(opened.database_id(), body.name.as_deref())
    {
        Ok(true) => Err(crate::share_cache::ShareCacheError::Invalid(
            "database selector already in use",
        )),
        Ok(false) => crate::share_link::register(&host.home, &opened, body.name.as_deref()),
        Err(_) => Err(crate::share_cache::ShareCacheError::Io),
    };
    // The store of the database opens now, with the one open, and joins the table.
    let registered = match registered {
        Ok(share) => install_received(host, share).await,
        Err(error) => Err(error),
    };
    if registered.is_ok() {
        crate::log_sync::wake_loop();
    }
    registration_reply(registered, ctx, host).await
}

fn row(entry: &Entry) -> Value {
    json!({
        "id": entry.id,
        "name": entry.name,
        "kind": entry.kind.as_str(),
        "spec": entry.spec,
        "access": "owner",
        "state": "ready",
        "sharingMode": entry.spec.as_ref().filter(|spec| {
            database_policy::SpecBinding::is_whole_database_name(&spec.name) && spec.version == 1
        }).map(|_| "whole_database"),
    })
}

async fn shared_database(host: &Host, share: &RegisteredShare) -> Value {
    let mut value = json!(share);
    // The replica's rows answer: ready once it holds the birth, and the role
    // the owner's grants give this node.
    let (ready, role) = if share.signed_log {
        let state = Box::pin(crate::log_sync::member_state(host, share)).await;
        (state.ready, state.role)
    } else {
        (false, None)
    };
    value["state"] = json!(if ready { "ready" } else { "restoring" });
    value["access"] = json!("reader");
    if let Some(role) = role {
        value["selfAccess"] = json!({ "role": role });
    }
    value["kind"] = json!("received");
    if share.whole_database() {
        value["sharingMode"] = json!("whole_database");
    }
    value["publish"] = crate::log_sync::publish_row(share.id.as_str(), share.signed_log);
    described(host, share.id.as_str(), value).await
}

/// Open the store of a received database that was registered, with the one open, and add
/// it to the table of the host.
async fn install_received(
    host: &Host,
    share: RegisteredShare,
) -> Result<RegisteredShare, crate::share_cache::ShareCacheError> {
    if let Some(entry) = registered_share::entry_of(&host.home, &share)? {
        // The store opens once this node learned the birth of the database: now, when the
        // relay gives it, or in the turn that learns it. A database the owner swept takes
        // the newest snapshot before its store opens.
        let id = entry.id.clone();
        host.databases
            .wait(entry, crate::host::databases::NOT_ASKED);
        if let Waited::Failed(error) = crate::log_sync::open_waiting(host, &id).await {
            tracing::warn!(target: "lastdbd::boot", %id, %error, "a received database did not open");
            return Err(crate::share_cache::ShareCacheError::Io);
        }
    }
    Ok(share)
}

async fn registration_reply(
    result: Result<RegisteredShare, crate::share_cache::ShareCacheError>,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    use crate::share_cache::ShareCacheError;
    match result {
        Ok(share) => {
            let database = shared_database(host, &share).await;
            json_ok(&envelope(&json!({ "database": database }), &ctx.user_id))
        }
        Err(ShareCacheError::Invalid("database selector")) => {
            error_response(400, "invalid database selector", ctx)
        }
        Err(error @ ShareCacheError::Invalid(_)) => error_response(400, &error.to_string(), ctx),
        Err(ShareCacheError::Unavailable) => error_response(404, "database is not registered", ctx),
        Err(_) => error_response(503, "database registration is unavailable", ctx),
    }
}

fn share_conflict(
    host: &Host,
    name: &str,
    id: Option<&str>,
    ctx: &AccessContext,
) -> Result<Vec<String>, UdsResponse> {
    let Ok(shares) = registered_share::list(&host.home) else {
        return Err(error_response(503, "database registry is unavailable", ctx));
    };
    if shares
        .iter()
        .any(|share| share.name.as_deref() == Some(name) || id == Some(share.id.as_str()))
    {
        return Err(error_response(
            409,
            "database name or ID is already registered",
            ctx,
        ));
    }
    Ok(shares
        .into_iter()
        .map(|share| share.id.as_str().to_owned())
        .collect())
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
    #[serde(default)]
    kind: Option<String>,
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
