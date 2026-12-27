//! Owned database creation, catalog listing, and open-link accept.

use lastdb_api::{
    AcceptDatabaseLinkRequest, CreateDatabaseRequest, DatabaseRowState, DatabasesDatabaseReply,
    DatabasesListItem, DatabasesListReply, Error,
};

use super::reply::HostError;
use crate::host::owned::{self, Entry, OwnedError, ReadKey};
use crate::host::Host;
use crate::log_sync::Waited;

/// The longest share link an accept reads.
const LINK_LIMIT: usize = 4 * 1024;

/// `POST /api/v2/databases`: create a database, or join one another device of this owner created.
pub(super) async fn create(
    body: CreateDatabaseRequest,
    idempotency_key: Option<&str>,
    host: &Host,
) -> Result<DatabasesDatabaseReply, Error> {
    owned::validate_create(&body.name).map_err(fail)?;
    let source = create_source(idempotency_key, &body)
        .map_err(|message| HostError::new(lastdb_api::ErrorCode::InvalidRequest, message))?;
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
            |id, salt| {
                let owner = host.keypair.public_key_bytes();
                crate::log_sync::creation::mint(&host.home, id, owner, salt)
            },
        )
        .await;
    // Opening can download a snapshot. Another database can be made or joined meanwhile.
    drop(creating);
    match created {
        Ok(entry) => {
            #[cfg(feature = "direct-r2-dev")]
            crate::log_sync::prepare_created(host, &entry.id).await;
            // A database this device joins opens once the relay gives its birth. Until then
            // it waits, and the reply names it as any registered database.
            if let Waited::Failed(error) = crate::log_sync::open_waiting(host, &entry.id).await {
                return Err(HostError::new(
                    lastdb_api::ErrorCode::Busy,
                    format!("the database did not open: {error}"),
                )
                .into());
            }
            crate::log_sync::wake_retry_now();
            let database = describe_entry(host, &entry).await;
            Ok(DatabasesDatabaseReply { database })
        }
        Err(error) => Err(fail(error)),
    }
}

/// Where a create takes its database id from. A create may name a retry key in
/// `Idempotency-Key`: the node derives the database and its birth from it, so a retry returns
/// the same database. It may instead name the id (`database`) of a database another device of this
/// owner created, to join it; that device has no birth material and takes the birth from the relay.
fn create_source(
    idempotency_key: Option<&str>,
    body: &CreateDatabaseRequest,
) -> Result<owned::Source, &'static str> {
    match (idempotency_key, body.database.as_deref()) {
        (None, None) => Ok(owned::Source::Fresh),
        (Some(_), Some(_)) => Err("a join by database takes no Idempotency-Key"),
        (Some(key), None) if valid_create_key(key) => Ok(owned::Source::Keyed(key.to_owned())),
        (Some(_), None) => Err("the Idempotency-Key of a create is 1 to 128 visible ASCII bytes"),
        (None, Some(id)) if mutation_log::DatabaseId::from_hex(id).is_ok() => {
            Ok(owned::Source::Join(id.to_owned()))
        }
        (None, Some(_)) => Err("database is a 64-hex database id"),
    }
}

fn valid_create_key(key: &str) -> bool {
    (1..=crate::database_creation::MAX_CREATE_KEY).contains(&key.len())
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

/// `GET /api/v2/databases`: every database of this node.
pub(super) async fn list(host: &Host) -> Result<DatabasesListReply, Error> {
    let mut databases = Vec::new();
    for entry in &host.owned.rows() {
        databases.push(describe_entry(host, entry).await);
    }
    Ok(DatabasesListReply {
        sync_notice: host.cloud_sync.billing_notice(),
        next_cursor: None,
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
    let Some(Ok(database)) = host.databases.find(id) else {
        return item;
    };
    if let Ok((held, role)) = Box::pin(crate::log_sync::held(host, id, &database.store)).await {
        item.may = Some(held);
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

/// `POST /api/v2/databases/accept`: register a database from a share link.
pub(super) async fn accept(
    body: AcceptDatabaseLinkRequest,
    host: &Host,
) -> Result<DatabasesDatabaseReply, Error> {
    if body.link.len() > LINK_LIMIT {
        return Err(HostError::new(lastdb_api::ErrorCode::InvalidRequest, "invalid link").into());
    }
    let opened = match crate::share_link::open(&body.link) {
        Ok(opened) => opened,
        Err(message) => {
            return Err(HostError::new(lastdb_api::ErrorCode::InvalidRequest, message).into());
        }
    };
    #[cfg(not(feature = "direct-r2-dev"))]
    if opened.is_direct_r2() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "this build cannot open a direct R2 public read link",
        )
        .into());
    }
    let creating = host.owned.lock_creating().await;
    let accepted = host
        .owned
        .accept(&creating, host, &body.link, &opened, body.name.as_deref());
    drop(creating);
    match accepted {
        Ok(entry) => {
            if let Waited::Failed(error) = crate::log_sync::open_waiting(host, &entry.id).await {
                tracing::warn!(
                    target: "lastdbd::boot",
                    id = %entry.id,
                    %error,
                    "a received database did not open"
                );
                return Err(fail(OwnedError::Unavailable));
            }
            crate::log_sync::wake_retry_now();
            let database = describe_entry(host, &entry).await;
            Ok(DatabasesDatabaseReply { database })
        }
        Err(error) => Err(fail(error)),
    }
}

fn row(entry: &Entry) -> DatabasesListItem {
    DatabasesListItem {
        id: entry.id.clone(),
        name: entry.name.clone(),
        state: DatabaseRowState::Ready,
        ..DatabasesListItem::default()
    }
}

async fn received_row(host: &Host, entry: &Entry, owner: &str) -> DatabasesListItem {
    let ready = Box::pin(crate::log_sync::holds_creation(host, &entry.id)).await;
    DatabasesListItem {
        id: entry.id.clone(),
        owner: Some(owner.to_owned()),
        name: entry.name.clone(),
        state: if ready {
            DatabaseRowState::Ready
        } else {
            DatabaseRowState::Restoring
        },
        publish: Some(crate::log_sync::publish_row(&entry.id, true)),
        ..DatabasesListItem::default()
    }
}

fn fail(error: OwnedError) -> Error {
    HostError::from(error).into()
}
