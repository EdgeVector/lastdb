//! The signed-log side of an `/v1/write` to a shared database.
//!
//! The personal database and each shared database this node owns sign a write
//! in the commit that stores it (`crate::database_author`); after the commit
//! the entries of a shared database are taken into its history and sync wakes.
//! A write to a received database under a write lease is signed after its
//! commit (`mirror_received`).

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{KeyValue, Mutation, MutationType};
use serde_json::Value;

use crate::exec::reply::HostError;
use crate::host::Host;
use crate::log_sync::owned_attachment::{OwnedFile, OwnedInline};
use crate::log_sync::{wake_loop, write_target, OwnedMutation};

/// The 64-hex database id when `selector` names an owned shareable database or
/// a received signed-log share.
pub(super) fn shared_database_id(host: &Host, selector: Option<&str>) -> Option<String> {
    let selector = selector?;
    if let Ok(entry) = crate::host::owned::find_shareable_database(&host.home, selector) {
        return Some(entry.id);
    }
    if let Ok(Some(share)) = crate::registered_share::resolve(&host.home, selector) {
        if share.signed_log {
            return Some(share.id.as_str().to_owned());
        }
    }
    None
}

/// Hold the per-database async write lock across commit + mirror for an owned
/// shareable database or a received signed-log share so `pull::rematerialize`
/// and `incorporate::resolve_owned` cannot interleave.
pub(super) async fn lock_shared_write(
    host: &Host,
    selector: Option<&str>,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    let id = shared_database_id(host, selector)?;
    let lock = crate::log_sync::histories_for(host).write_lock(&id);
    Some(lock.lock_owned().await)
}

/// True when `selector` names an owned shareable database or a received
/// signed-log share.
pub(super) fn is_shared_target(host: &Host, selector: Option<&str>) -> bool {
    shared_database_id(host, selector).is_some()
}

/// Refuse shared-history key shapes that cannot be encoded on the wire.
pub(super) fn check_shared_item(index: usize, key: &KeyValue) -> Result<(), HostError> {
    if key.range.is_some()
        && key
            .hash
            .as_deref()
            .is_some_and(|h| h.contains(mutation_log::RANGE_SEPARATOR))
    {
        return Err(super::bad("hash key cannot contain unit separator").at(index));
    }
    Ok(())
}

/// Enforce the deterministic shared-database 64 KiB `StoredRecord` cap before
/// FoldDB commits a shared write, matching `signed_history_materialize` so an
/// acknowledged write cannot later fail materialization.
pub(super) fn check_shared_mutation(
    store: &FoldDB,
    index: usize,
    mutation: &Mutation,
) -> Result<(), HostError> {
    if mutation.mutation_type == MutationType::Delete {
        return Ok(());
    }
    let Some(hash) = mutation.key_value.hash.as_deref().filter(|h| !h.is_empty()) else {
        return Ok(());
    };
    let key = signed_history_materialize::canonical_record_key(
        store,
        &mutation.schema_name,
        hash,
        mutation.key_value.range.as_deref(),
    )
    .and_then(|rk| signed_history_materialize::key_value(store, &mutation.schema_name, &rk))
    .unwrap_or_else(|_| mutation.key_value.clone());
    let alternates = signed_history_materialize::resolve_alternates(
        store,
        &mutation.schema_name,
        mutation.alternates.clone(),
    )
    .unwrap_or_else(|_| mutation.alternates.clone());
    let target = RecordTarget {
        schema: mutation.schema_name.clone(),
        key,
        alternates,
    };
    let file = mutation.file.clone();
    let inline_file = match &mutation.inline_write {
        Some(fold_db::record_value::InlineWrite::Put(file)) => Some(file.marker.clone()),
        Some(fold_db::record_value::InlineWrite::Clear) | None => None,
    };
    // Inline Put also charges the base64 payload against the 64 KiB record cap
    // via the marker size already stored on the marker; the separate inline row
    // is bounded by MAX_INLINE_FILE_BYTES at link time.
    signed_history_materialize::check_shared_record_size_with_attachments(
        &target,
        &mutation.record_fields,
        file,
        inline_file,
    )
    .map_err(|error| HostError::from(error).at(index))
}

/// Capture canonical schema/key/fields/alternates for the signed-history mirror.
pub(super) fn plan(
    store: &FoldDB,
    mutations: &[Mutation],
) -> Result<Vec<OwnedMutation>, HostError> {
    mutations
        .iter()
        .enumerate()
        .map(|(index, mutation)| {
            let hash = mutation
                .key_value
                .hash
                .as_deref()
                .ok_or_else(|| super::bad("shared write has no primary hash").at(index))?;
            let record_key = signed_history_materialize::canonical_record_key(
                store,
                &mutation.schema_name,
                hash,
                mutation.key_value.range.as_deref(),
            )
            .map_err(|error| super::bad(error).at(index))?;
            let mut mutation = mutation.clone();
            mutation.key_value =
                signed_history_materialize::key_value(store, &mutation.schema_name, &record_key)
                    .map_err(|error| super::bad(error).at(index))?;
            if mutation.mutation_type != MutationType::Delete {
                mutation.alternates = signed_history_materialize::resolve_alternates(
                    store,
                    &mutation.schema_name,
                    mutation.alternates,
                )
                .map_err(|error| super::bad(error).at(index))?;
            }
            Ok(OwnedMutation {
                mutation,
                record_key,
                file: OwnedFile::Keep,
            })
        })
        .collect()
}

/// Attach file and inline intents from mutations onto planned entries.
/// A Keep is resolved to the retained attachment so history winners stay
/// self-contained for late joiners.
pub(super) async fn attach_files(
    host: &Host,
    database_id: &str,
    store: &fold_db::fold_db_core::FoldDB,
    signed: &mut [OwnedMutation],
    mutations: &[Mutation],
) -> Result<(), HostError> {
    if signed.len() != mutations.len() {
        return Err(HostError::internal(
            "signed history plan length differs from the write list",
        ));
    }
    let histories = crate::log_sync::histories_for(host);
    for (item, mutation) in signed.iter_mut().zip(mutations.iter()) {
        if mutation.mutation_type == MutationType::Delete {
            continue;
        }
        item.file = OwnedFile::from_mutation(mutation.file_write.as_ref(), mutation.file.as_ref())
            .map_err(super::bad)?;
        item.file = item
            .file
            .clone()
            .resolve_keep(
                &histories,
                database_id,
                store,
                &item.mutation.schema_name,
                &item.record_key,
            )
            .await
            .map_err(super::bad)?;
        item.mutation.inline_write = OwnedInline::from_mutation(mutation.inline_write.as_ref())
            .resolve_keep(
                &histories,
                database_id,
                &item.mutation.schema_name,
                &item.record_key,
            )
            .map_err(super::bad)?
            .as_write();
    }
    Ok(())
}

/// The 64-hex id of the shared database this node owns that `selector` names.
fn owned_shareable_id(host: &Host, selector: Option<&str>) -> Option<String> {
    let target = write_target(host, selector)?;
    if target.personal {
        return None;
    }
    crate::host::owned::find_shareable_database(&host.home, &target.id)
        .ok()
        .map(|entry| entry.id)
}

/// Before the commit of a write to a shared database this node owns: the store
/// signs each mutation as it commits it, so each mutation carries what its entry
/// says. That is the canonical key and alternates of the plan, and an attachment
/// the write keeps, carried again so a late joiner materializes the same record.
/// A database whose birth this node does not know yet cannot sign.
pub(super) fn prepare_owned(
    host: &Host,
    selector: Option<&str>,
    store: &FoldDB,
    signed: &[OwnedMutation],
    mutations: &mut [Mutation],
) -> Result<(), HostError> {
    let Some(id) = owned_shareable_id(host, selector) else {
        return Ok(());
    };
    if signed.len() != mutations.len() {
        return Err(HostError::internal(
            "signed history plan length differs from the write list",
        ));
    }
    if let Err(error) = crate::log_sync::fold_owned_committed(host, &id) {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %error,
            "the history of a shared database is behind its store"
        );
    }
    if !crate::log_sync::owned_can_sign(host, &id) {
        return Err(HostError::new(
            503,
            "this database has no signed birth on this node; sync first",
        )
        .with_retry_after(crate::exec::database_share::RETRY_AFTER_SECS));
    }
    for (index, (item, mutation)) in signed.iter().zip(mutations.iter_mut()).enumerate() {
        mutation.key_value = item.mutation.key_value.clone();
        if mutation.mutation_type == MutationType::Delete {
            continue;
        }
        mutation.alternates = item.mutation.alternates.clone();
        if mutation.file_write.is_none() {
            if let OwnedFile::Put { marker, plain } = &item.file {
                let write = store
                    .db_ops()
                    .records()
                    .seal_record_file(plain, marker.name.clone(), marker.media_type.clone())
                    .map_err(|error| HostError::from(error).at(index))?;
                mutation.file = Some(marker.clone());
                mutation.file_write = Some(write);
            }
        }
        if mutation.inline_write.is_none() {
            mutation.inline_write = item.mutation.inline_write.clone();
        }
    }
    Ok(())
}

/// A write to a received database reaches here only while a write lease covers
/// this node (see `app_api::database`). Its entries are signed as direct
/// entries that name the lease. A selector that names no received database
/// signs nothing.
async fn mirror_received(
    host: &Host,
    selector: Option<&str>,
    signed: &[OwnedMutation],
    revisions: &mut [Value],
) -> Result<(), HostError> {
    let Some(selector) = selector else {
        return Ok(());
    };
    match crate::log_sync::mirror_received_write(host, selector, signed).await {
        Ok(Some(live)) => {
            for (slot, found) in revisions.iter_mut().zip(live) {
                if let Some(rev) = found {
                    *slot = Value::String(rev);
                }
            }
            Ok(())
        }
        Ok(None) => Ok(()),
        Err(error) => {
            let reply = error.reply();
            let mut refusal = HostError::new(reply.status, reply.message);
            if let Some(code) = reply.code {
                refusal = refusal.with_code(code);
            }
            Err(if reply.retry {
                refusal.with_retry_after(crate::exec::database_share::RETRY_AFTER_SECS)
            } else {
                refusal
            })
        }
    }
}

/// After the commit. A write to the personal database or to a shared database
/// this node owns is in the store's spool already, signed: the entries of a
/// shared database go into its history, and sync wakes. A write to a received
/// database is signed by `mirror_received`.
pub(super) async fn mirror_committed(
    host: &Host,
    selector: Option<&str>,
    signed: &[OwnedMutation],
    revisions: &mut [Value],
) -> Result<(), HostError> {
    let Some(target) = write_target(host, selector) else {
        return Box::pin(mirror_received(host, selector, signed, revisions)).await;
    };
    if !target.personal {
        // The write is committed and signed. When the history cannot take it
        // now, the sender takes it from the spool before it goes up.
        if let Err(error) = crate::log_sync::fold_owned_committed(host, &target.id) {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                "a committed write is in the spool but not yet in the history"
            );
        }
    }
    wake_loop();
    Ok(())
}
