//! The directory files that only the relay writes: the inventory of an owner, and `latest`,
//! `streams` and `grants` of a database. Each is a list of facts that the owner or a member sealed.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use cloud_log_storage::{
    directory::{Announcement, AnnouncementKind, Directory},
    GrantRegistration, InventoryPointer, ObjectKey, WriteBegin, WriteCondition, WriteReceipt,
    WriteTarget,
};
use sha2::{Digest, Sha256};

use super::disk::{index_grant, Lease};
use super::{denied, Access};
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::handlers::AppState;

fn conflict() -> ApiError {
    ApiError::conflict("direct_r2.directory")
}

fn bad_fact(_: String) -> ApiError {
    ApiError::invalid("direct_r2.fact")
}

/// Replace the inventory of an owner. The caller signs it with the locator as its scope.
pub(super) async fn inventory(
    state: &AppState,
    caller: &Caller,
    event: &Announcement,
) -> ApiResult<WriteReceipt> {
    let AnnouncementKind::Inventory {
        revision,
        inventory_sha256,
        inventory_bytes,
    } = &event.kind
    else {
        return Err(ApiError::invalid("direct_r2.fact"));
    };
    if event.database_id != event.owner_locator {
        return Err(ApiError::invalid("database_id"));
    }
    let key = event.validate(&caller.database_id).map_err(bad_fact)?;
    let sealed = event.evidence().map_err(bad_fact)?;
    InventoryPointer {
        revision: *revision,
        inventory_sha256: inventory_sha256.clone(),
        inventory_bytes: *inventory_bytes,
    }
    .verify_bytes(&sealed)
    .map_err(bad_fact)?;
    let locator = state.cloud_log.locator(&caller.signer).await?;
    if locator.as_ref() != Some(&event.owner_locator) {
        return Err(denied());
    }
    let etag = publish(state, event, &key, &event.owner_locator).await?;
    Ok(WriteReceipt {
        bytes: sealed.len() as u64,
        blob_id: event.event_id.clone(),
        etag,
    })
}

/// An uploaded fact advances the directory file it belongs to. Other objects change nothing here.
pub(super) async fn evidence(
    state: &AppState,
    access: &Access,
    key: &ObjectKey,
    request: &WriteBegin,
    drops: Option<u64>,
) -> ApiResult<()> {
    let WriteTarget::Evidence {
        database_id,
        event_id,
        fact,
    } = &request.target
    else {
        return register_grant(state, access, request.grant_registration.as_ref()).await;
    };
    let raw = state
        .cloud_log
        .object(key.as_str())
        .await?
        .ok_or_else(conflict)?;
    let event = Announcement {
        owner_locator: access.locator.clone(),
        prefix: request.prefix.clone(),
        database_id: database_id.clone(),
        event_id: event_id.clone(),
        kind: fact.clone(),
        sealed: STANDARD.encode(raw),
    };
    let directory = event.validate(database_id).map_err(|_| conflict())?;
    if let AnnouncementKind::Snapshot { .. } = fact {
        snapshot_is_complete(state, &event).await?;
        let held = state.cloud_log.database(database_id).await?.drops;
        if drops.is_some_and(|seen| seen != held) {
            return Err(ApiError::conflict("direct_r2.drops"));
        }
    }
    publish(state, &event, &directory, database_id).await?;
    match fact {
        AnnouncementKind::Snapshot { .. } => {
            let mut row = state.cloud_log.database(database_id).await?;
            // The snapshot that a move waits for is complete with its first `latest`.
            if row.prefix == event.prefix && row.snapshot.take().is_some() {
                state.cloud_log.save_database(database_id, &row).await?;
            }
            Ok(())
        }
        AnnouncementKind::Grant {
            grant_id,
            grantee,
            role,
            until_ms,
        } => {
            let grant = GrantRegistration {
                grant_id: grant_id.clone(),
                grantee: grantee.clone(),
                role: *role,
                until_ms: *until_ms,
            };
            if request
                .grant_registration
                .as_ref()
                .is_some_and(|named| *named != grant)
            {
                return Err(ApiError::invalid("direct_r2.grant"));
            }
            register_grant(state, access, Some(&grant)).await
        }
        _ => register_grant(state, access, request.grant_registration.as_ref()).await,
    }
}

/// `latest` may name a snapshot only when its manifest and the list of streams are stored.
async fn snapshot_is_complete(state: &AppState, event: &Announcement) -> ApiResult<()> {
    let AnnouncementKind::Snapshot {
        generation,
        manifest_id,
        manifest_sha256,
        manifest_bytes,
        ..
    } = &event.kind
    else {
        return Ok(());
    };
    let database_id = event.database_id.clone();
    let key_of = |target: WriteTarget| {
        target
            .key_at(&event.owner_locator, event.prefix.as_deref())
            .map_err(|_| conflict())
    };
    let manifest = key_of(WriteTarget::Manifest {
        database_id: database_id.clone(),
        generation: generation.clone(),
        manifest_id: manifest_id.clone(),
    })?;
    let lease = state
        .cloud_log
        .lease(&event.database_id, manifest.as_str())
        .await?
        .ok_or_else(conflict)?;
    if lease.request.blob_id != *manifest_sha256 || lease.request.bytes != *manifest_bytes {
        return Err(conflict());
    }
    let streams = key_of(WriteTarget::Streams { database_id })?;
    for key in [&manifest, &streams] {
        if state.cloud_log.object_bytes(key.as_str()).await?.is_none() {
            return Err(conflict());
        }
    }
    Ok(())
}

/// Write the next revision of one directory file. A repeated fact leaves it as it is.
async fn publish(
    state: &AppState,
    event: &Announcement,
    key: &ObjectKey,
    scope: &str,
) -> ApiResult<String> {
    let held = state.cloud_log.object(key.as_str()).await?;
    let current = held
        .as_deref()
        .map(Directory::parse)
        .transpose()
        .map_err(|_| conflict())?;
    let next = event.advance(current.as_ref()).map_err(|_| conflict())?;
    let raw = match (next, held) {
        (Some(next), _) => {
            let raw = next.encode().map_err(|_| conflict())?;
            state.cloud_log.write_object(key.as_str(), &raw).await?;
            raw
        }
        (None, Some(raw)) => raw,
        (None, None) => return Err(conflict()),
    };
    let digest = format!("{:x}", Sha256::digest(&raw));
    let receipt = WriteReceipt {
        bytes: raw.len() as u64,
        blob_id: digest.clone(),
        etag: format!("\"{digest}\""),
    };
    let etag = receipt.etag.clone();
    let lease = Lease {
        request: WriteBegin {
            owner_locator: event.owner_locator.clone(),
            prefix: event.prefix.clone(),
            target: event.target(),
            upload_id: digest.clone(),
            bytes: receipt.bytes,
            blob_id: digest,
            condition: WriteCondition::CreateOnly,
            grant_registration: None,
        },
        writer: None,
        receipt: Some(receipt),
    };
    state
        .cloud_log
        .save_lease(scope, key.as_str(), &lease)
        .await?;
    Ok(etag)
}

async fn register_grant(
    state: &AppState,
    access: &Access,
    grant: Option<&GrantRegistration>,
) -> ApiResult<()> {
    let Some(grant) = grant else {
        return Ok(());
    };
    let id = access.database.to_hex();
    let mut row = state.cloud_log.database(&id).await?;
    if !row.grants.contains(grant) {
        row.grants.push(grant.clone());
        state.cloud_log.save_database(&id, &row).await?;
    }
    let mut index = state.grants.lock().await;
    index_grant(&mut index, &access.database, grant)
}
