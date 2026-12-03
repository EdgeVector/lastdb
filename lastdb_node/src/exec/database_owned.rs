//! Owned database creation, catalog listing, and open-link accept.

use lastdb_api::limits::headers::IDEMPOTENCY_KEY;
use lastdb_api::{
    AcceptDatabaseLinkRequest, CreateDatabaseRequest, DatabasesDatabaseReply, DatabasesListItem,
    DatabasesListReply,
};

use super::*;
use crate::host::owned::{self, Entry, OwnedError, ReadKey};
use crate::log_sync::Waited;
use serde_json::Value;

pub(super) const ACCEPT_PATH: &str = "/api/databases/accept";
const BODY_LIMIT: usize = 4 * 1024;

pub(super) async fn create(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let Some(body) = decode::<CreateDatabaseRequest>(req, BODY_LIMIT) else {
        return error_response(400, create_decode_message(req), ctx);
    };
    if let Err(error) = owned::validate_create(&body.name) {
        return fail(error, ctx);
    }
    let source = match create_source(req, &body) {
        Ok(source) => source,
        Err(message) => return error_response(400, message, ctx),
    };
    let policy = if body.multi_writer == Some(true) {
        if body.database_id.is_some() {
            return error_response(
                400,
                "a joined database learns its policy from its birth",
                ctx,
            );
        }
        if let Err(message) = crate::log_sync::require_multi_writer_relay(host).await {
            return error_response(503, &message, ctx);
        }
        mutation_log::DatabasePolicy::MultiWriter
    } else {
        mutation_log::DatabasePolicy::Publisher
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
                policy,
            },
            |id, seed, keyed_salt| {
                let owner = host.keypair.public_key_bytes();
                crate::log_sync::birth::mint(&host.home, id, owner, seed, keyed_salt, policy)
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
            crate::log_sync::wake_retry_now();
            let database = describe_entry(host, &entry).await;
            json_ok(&DatabasesDatabaseReply {
                ok: true,
                user_hash: ctx.user_id.clone(),
                database,
            })
        }
        Err(error) => fail(error, ctx),
    }
}

/// Where a create takes its database id from. A create may name a retry key in
/// `Idempotency-Key`: the node derives the database and its birth from it, so a retry returns
/// the same database. It may instead name the `databaseId` of a database another device of this
/// owner created, to join it; that device has no birth material and takes the birth from the relay.
fn create_source(
    req: &UdsRequest,
    body: &CreateDatabaseRequest,
) -> Result<owned::Source, &'static str> {
    match (req.header(IDEMPOTENCY_KEY), body.database_id.as_deref()) {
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
    json_ok(&DatabasesListReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        databases,
    })
}

async fn describe_entry(host: &Host, entry: &Entry) -> DatabasesListItem {
    let item = match &entry.read_key {
        ReadKey::Derived => row(entry),
        ReadKey::Given { owner, .. } => received_row(host, entry, owner).await,
    };
    described(host, &entry.id, item).await
}

/// Add to the row of a database what every database answers the same way: whether a call
/// that names no database reaches it (`default`), what `admit` lets this node's key do in
/// it now (`may`), and the role its grants give this node (`role`). A database whose store
/// is not open yet has no `may`.
async fn described(host: &Host, id: &str, mut item: DatabasesListItem) -> DatabasesListItem {
    item.default = Some(id == host.owned.default_id());
    let Some(database) = host.databases.get(id) else {
        return item;
    };
    if let Ok((held, role)) = Box::pin(crate::log_sync::held(host, id, &database.store)).await {
        item.may = Some(held);
        if let Some(policy) = crate::database_author::of(&host.home, id)
            .map(|author| author.policy())
            .filter(|policy| !policy.is_publisher())
        {
            item.policy = Some(match policy {
                mutation_log::DatabasePolicy::Publisher => "publisher".to_owned(),
                mutation_log::DatabasePolicy::MultiWriter => "multi_writer".to_owned(),
            });
        }
        item.role = role.map(api_role);
    }
    item
}

fn api_role(role: mutation_log::Role) -> lastdb_api::Role {
    match role {
        mutation_log::Role::Read => lastdb_api::Role::Read,
        mutation_log::Role::Submit => lastdb_api::Role::Submit,
        mutation_log::Role::Write => lastdb_api::Role::Write,
    }
}

pub(super) async fn accept(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    if req.body.len() > 4096 {
        return error_response(400, "invalid link", ctx);
    }
    let Ok(body) = serde_json::from_slice::<AcceptDatabaseLinkRequest>(&req.body) else {
        return error_response(400, "invalid link", ctx);
    };
    let Ok(opened) = crate::share_link::open(&body.link) else {
        return error_response(400, "invalid link", ctx);
    };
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
            crate::log_sync::wake_retry_now();
            let database = describe_entry(host, &entry).await;
            json_ok(&DatabasesDatabaseReply {
                ok: true,
                user_hash: ctx.user_id.clone(),
                database,
            })
        }
        Err(error) => fail(error, ctx),
    }
}

fn row(entry: &Entry) -> DatabasesListItem {
    DatabasesListItem {
        id: entry.id.clone(),
        name: entry.name.clone(),
        state: "ready".to_owned(),
        ..DatabasesListItem::default()
    }
}

async fn received_row(host: &Host, entry: &Entry, owner: &str) -> DatabasesListItem {
    let ready = Box::pin(crate::log_sync::holds_birth(host, &entry.id)).await;
    DatabasesListItem {
        id: entry.id.clone(),
        publisher: Some(owner.to_owned()),
        name: entry.name.clone(),
        state: if ready { "ready" } else { "restoring" }.to_owned(),
        publish: Some(crate::log_sync::publish_row(&entry.id, true)),
        ..DatabasesListItem::default()
    }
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
