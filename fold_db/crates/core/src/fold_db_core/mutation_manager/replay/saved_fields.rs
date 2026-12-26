//! Replay mutation helpers and saved-field conversions for `file_required` schemas.

use super::records::ReplayAttachmentSlots;
use super::MutationManager;
use crate::fold_db_core::mutation_manager::replace::{replacement_metadata, validate_fields};
use crate::schema::types::{
    cas::CasExpectation, FileWrite, KeyValue, Mutation, MutationType, Schema,
};
use crate::schema::SchemaError;
use crate::storage::format::metadata::{ReplayStamp, SavedReplayFields};
use lastdb_model::record_replacement::RecordTarget;
use lastdb_model::record_value::{InlineFile, InlineWrite, RecordMeta, StoredRecord};
use std::collections::HashMap;

/// Whether the record holds an external file after `mutation` applies on top of `live`.
pub(super) fn has_file(mutation: &Mutation, live: Option<&StoredRecord>) -> bool {
    match &mutation.file_write {
        Some(
            FileWrite::Put(_)
            | FileWrite::Chunks(_)
            | FileWrite::LocalPath(_)
            | FileWrite::Deferred(_)
            | FileWrite::Missing,
        ) => true,
        Some(FileWrite::Clear) => false,
        // An inline-only write leaves the external file slot alone.
        None => live.is_some_and(|record| record.file.is_some()),
    }
}

pub(super) fn saved_from_mutation(
    schema: &Schema,
    mutation: &Mutation,
    stamp: &ReplayStamp,
    live: Option<&StoredRecord>,
    inline_file: Option<InlineFile>,
) -> Result<SavedReplayFields, SchemaError> {
    let key = MutationManager::canonical_primary_key(schema, &mutation.key_value)?;
    let target = RecordTarget {
        schema: schema.name.clone(),
        key,
    };
    target
        .validate(schema.require_record_keys()?)
        .map_err(SchemaError::InvalidData)?;
    let fields = validate_fields(schema, &mutation.record_fields)?;
    let writer = mutation
        .writer
        .clone()
        .unwrap_or_else(|| stamp.signer.clone());
    let created_by = live
        .and_then(|r| r.created_by.clone())
        .or_else(|| Some(writer.clone()));
    Ok(SavedReplayFields {
        fields,
        writer,
        created_by,
        meta: replacement_metadata(mutation),
        time_ms: Some(stamp.time_ms),
        inline_file,
        extra: disk_format::dto_store::UnknownMembers::new(),
    })
}

pub(super) fn saved_from_live(
    live: &StoredRecord,
    fallback_writer: &str,
    inline_file: Option<InlineFile>,
) -> SavedReplayFields {
    let writer = live
        .updated_by
        .clone()
        .unwrap_or_else(|| fallback_writer.to_owned());
    SavedReplayFields {
        fields: live.fields.clone(),
        writer,
        created_by: live.created_by.clone(),
        meta: live
            .meta
            .clone()
            .and_then(RecordMeta::drop_reserved_authors),
        time_ms: Some(live.stamp.time_ms),
        inline_file,
        extra: disk_format::dto_store::UnknownMembers::new(),
    }
}

pub(super) fn mutation_from_saved(
    schema: &str,
    key: KeyValue,
    saved: &SavedReplayFields,
) -> Mutation {
    let target = RecordTarget {
        schema: schema.to_owned(),
        key,
    };
    let fields: HashMap<_, _> = saved
        .fields
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let mut mutation = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        target,
        fields,
        MutationType::Create,
        CasExpectation::Absent,
    );
    if let Some(meta) = saved
        .meta
        .clone()
        .and_then(RecordMeta::drop_reserved_authors)
    {
        mutation.source_file_name = meta.source_file_name;
        if !meta.metadata.is_empty() {
            mutation.metadata = Some(meta.metadata.into_iter().collect());
        }
    }
    mutation.writer = Some(saved.writer.clone());
    mutation.copied_authorship = Some((saved.created_by.clone(), Some(saved.writer.clone())));
    mutation.imported_written_at = saved.time_ms.map(|ms| ms.saturating_mul(1_000_000));
    mutation.inline_write = saved.inline_file.clone().map(InlineWrite::Put);
    mutation
}

/// Resolve the winning inline file to preserve when deferring a `file_required` record.
pub(super) async fn resolve_saved_inline(
    manager: &MutationManager,
    address: &str,
    inline_write: Option<&InlineWrite>,
    live: Option<&StoredRecord>,
) -> Result<Option<InlineFile>, SchemaError> {
    match inline_write {
        Some(InlineWrite::Put(inline)) => return Ok(Some(inline.clone())),
        Some(InlineWrite::Clear) => return Ok(None),
        None => {}
    }
    if let Some(marker) = live.and_then(|record| record.inline_file.as_ref()) {
        return manager
            .db_ops
            .records()
            .format
            .open_inline_file(address, marker)
            .await
            .map_err(|error| SchemaError::InvalidData(error.to_string()));
    }
    Ok(manager
        .db_ops
        .metadata()
        .saved_replay_fields(address)
        .await?
        .and_then(|saved| saved.inline_file))
}

/// Apply an older winning inline-file change to a deferred `SavedReplayFields` entry.
pub(super) async fn patch_saved_inline(
    manager: &MutationManager,
    address: &str,
    mutation: &Mutation,
    deletes: bool,
) -> Result<(), SchemaError> {
    let metadata = manager.db_ops.metadata();
    let Some(mut saved) = metadata.saved_replay_fields(address).await? else {
        return Ok(());
    };
    if deletes || matches!(mutation.inline_write, Some(InlineWrite::Clear)) {
        saved.inline_file = None;
    } else if let Some(InlineWrite::Put(inline)) = &mutation.inline_write {
        saved.inline_file = Some(inline.clone());
    } else {
        return Ok(());
    }
    metadata
        .stage_saved_replay_fields(address, Some(&saved))
        .await
}

/// The stored record as a write of the same content, or a delete when there is none.
pub(super) fn as_mutation(schema: &str, key: KeyValue, record: Option<StoredRecord>) -> Mutation {
    let target = RecordTarget {
        schema: schema.to_owned(),
        key,
    };
    let kind = if record.is_some() {
        MutationType::Create
    } else {
        MutationType::Delete
    };
    let mut fields = HashMap::new();
    let mut meta = None;
    let mut copied_authorship = None;
    if let Some(record) = record {
        fields = record.fields.into_iter().collect();
        meta = record.meta;
        copied_authorship = Some((record.created_by, record.updated_by));
    }
    let mut mutation = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        target,
        fields,
        kind,
        CasExpectation::Absent,
    );
    if let Some(meta) = meta.and_then(RecordMeta::drop_reserved_authors) {
        mutation.source_file_name = meta.source_file_name;
        if !meta.metadata.is_empty() {
            mutation.metadata = Some(meta.metadata.into_iter().collect());
        }
    }
    mutation.copied_authorship = copied_authorship;
    mutation
}

pub(super) fn apply_attachment_patch(
    patched: &mut Mutation,
    mutation: &Mutation,
    deletes: bool,
    parts: ReplayAttachmentSlots,
) {
    if deletes {
        if parts.file {
            patched.file_write = Some(FileWrite::Clear);
        }
        if parts.inline {
            patched.inline_write = Some(InlineWrite::Clear);
        }
        return;
    }
    if parts.file {
        match &mutation.file_write {
            Some(
                fw @ (FileWrite::Put(_)
                | FileWrite::Chunks(_)
                | FileWrite::LocalPath(_)
                | FileWrite::Deferred(_)
                | FileWrite::Missing),
            ) => {
                patched.file = mutation.file.clone();
                patched.file_write = Some(fw.clone());
            }
            Some(FileWrite::Clear) => {
                patched.file = None;
                patched.file_write = Some(FileWrite::Clear);
            }
            None => {}
        }
    }
    if parts.inline {
        match &mutation.inline_write {
            Some(iw @ InlineWrite::Put(_)) => {
                patched.inline_write = Some(iw.clone());
            }
            Some(InlineWrite::Clear) => {
                patched.inline_write = Some(InlineWrite::Clear);
            }
            None => {}
        }
    }
}

/// Read-only scan returning digests of post-floor `SavedReplayFields` entries
/// incompatible with `target`.
pub(super) async fn incompatible_saved_replay_digests(
    manager: &MutationManager,
    schema_name: &str,
    floor: &ReplayStamp,
    target: &Schema,
) -> Result<std::collections::BTreeSet<String>, SchemaError> {
    let records = manager.db_ops.records();
    let prefix = records.format.saved_replay_prefix(schema_name);
    let (start, end) = lastdb_model::kind_partition::exact_prefix_bounds(&prefix);
    let store = records.format.metadata_reader();
    let runtime = manager.db_ops.native_runtime();
    let metadata = manager.db_ops.metadata();
    let mut walk = crate::db_operations::record_store::RangeWalk::new(
        start.as_bytes(),
        end.as_bytes(),
        crate::storage::format::SCHEMA_RELEASE_ROWS,
    );
    let mut digests = std::collections::BTreeSet::new();
    while !walk.done() {
        let rows = records.walk_store_step(&store, &mut walk).await?;
        if !rows.is_empty() {
            let keys = rows.into_iter().map(|(k, _)| k).collect();
            let page = crate::storage::disk_pack::transaction::scope(
                std::sync::Arc::clone(&runtime),
                metadata.incompatible_saved_replay_digests(schema_name, keys, floor, target),
            )
            .await?;
            digests.extend(page);
        }
    }
    Ok(digests)
}

/// Sweep `signed-replay-fields:schema:<space>:` entries whose winning stamp is
/// absent or at or below `floor`, or whose fields are incompatible with `target`.
/// Compatible predecessors in `recovered` are replayed in the same transaction as
/// the clear; digests whose recovered entries require a field-type change in
/// `target` are left untouched on disk and returned for deferred commit.
pub(super) async fn reconcile_saved_replay_floor(
    manager: &MutationManager,
    schema_name: &str,
    floor: &ReplayStamp,
    target: Option<&Schema>,
    replayed: &std::collections::BTreeSet<String>,
    recovered: &std::collections::BTreeMap<String, Vec<(ReplayStamp, Mutation)>>,
) -> Result<Vec<String>, SchemaError> {
    let records = manager.db_ops.records();
    let prefix = records.format.saved_replay_prefix(schema_name);
    let (start, end) = lastdb_model::kind_partition::exact_prefix_bounds(&prefix);
    let store = records.format.metadata_reader();
    let runtime = manager.db_ops.native_runtime();
    let metadata = manager.db_ops.metadata();
    let page_rows = if target.is_some() {
        32
    } else {
        crate::storage::format::SCHEMA_RELEASE_ROWS
    };
    let mut walk = crate::db_operations::record_store::RangeWalk::new(
        start.as_bytes(),
        end.as_bytes(),
        page_rows,
    );
    let has_recovered: std::collections::BTreeSet<String> = recovered
        .iter()
        .filter(|(_, list)| !list.is_empty())
        .map(|(d, _)| d.clone())
        .collect();
    let mut deferred = Vec::new();
    while !walk.done() {
        let rows = records.walk_store_step(&store, &mut walk).await?;
        if rows.is_empty() {
            continue;
        }
        let keys = rows.into_iter().map(|(k, _)| k).collect();
        let page_deferred = runtime
            .replay_accepted(crate::storage::disk_pack::transaction::scope(
                std::sync::Arc::clone(&runtime),
                async {
                    let live_schema = manager.resolve_replay_schema(schema_name).await?;
                    let skip: std::collections::BTreeSet<String> = live_schema
                        .as_ref()
                        .map_or_else(std::collections::BTreeSet::new, |live| {
                            recovered
                                .iter()
                                .filter(|(digest, entries)| {
                                    !replayed.contains(*digest)
                                        && entries.iter().any(|(_, m)| {
                                            manager.replay_compatible_address(live, m).is_none()
                                        })
                                })
                                .map(|(digest, _)| digest.clone())
                                .collect()
                        });
                    let (cleared, skipped) = metadata
                        .clear_saved_replay_at_floor(
                            schema_name,
                            keys,
                            floor,
                            target,
                            (&skip, &has_recovered),
                        )
                        .await?;
                    if let Some(live) = &live_schema {
                        for digest in cleared {
                            if replayed.contains(&digest) {
                                continue;
                            }
                            let Some(entries) = recovered.get(&digest) else {
                                continue;
                            };
                            for (rec_stamp, mutation) in entries {
                                let Some(address) =
                                    manager.replay_compatible_address(live, mutation)
                                else {
                                    continue;
                                };
                                manager
                                    .merge_recovered_record(
                                        live,
                                        &address,
                                        mutation.clone(),
                                        rec_stamp,
                                    )
                                    .await?;
                            }
                        }
                    }
                    Ok::<_, SchemaError>(skipped)
                },
            ))
            .await?;
        deferred.extend(page_deferred);
    }
    Ok(deferred)
}
