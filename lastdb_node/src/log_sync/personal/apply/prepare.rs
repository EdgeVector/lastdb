//! Clock clamping, attachment preparation, and invalid-record classification for [`super`].

use std::path::Path;

use fold_db::fold_db_core::mutation_manager::{ReplayStamp, ReplayStreamHead};
use fold_db::record_value::InlineWrite;
use fold_db::schema::types::{FileWrite, SchemaError};
use mutation_log::{EntryHeader, EntryId, SealOpener};

use super::super::body::{RecordChange, RecordFile};
use super::super::{files, Ctx};

/// The stamp an entry gives its record: the order value, then the node key, the
/// device id and the sequence number. This is the order of the store's stamp row.
pub(in crate::log_sync::personal) fn stamp_of(header: &EntryHeader) -> ReplayStamp {
    ReplayStamp {
        time_ms: header.time_ms,
        signer: header.signer.to_hex(),
        stream: header.stream.to_hex(),
        seq: header.seq,
        extra: disk_format::dto_store::UnknownMembers::new(),
    }
}

pub(in crate::log_sync::personal) fn failed(what: &str, error: &SchemaError) -> String {
    format!("{what}: {error}")
}

/// Maximum amount by which a remote non-owner member's entry may pull an owner's
/// local author clock ahead of wall clock time (5 minutes; enforced locally during replay
/// because LastDB Cloud relays opaque entries without inspecting entry timestamps).
const MAX_MEMBER_CLOCK_SKEW_MS: u64 = relay_protocol::MAX_MEMBER_FUTURE_SKEW_MS;

/// Maximum amount by which any remote entry (including an owner entry) may pull a
/// non-owner member's local author clock ahead of wall clock time (3.5 minutes — 30 seconds
/// below the 4-minute member pre-spool guard and 90 seconds below the owner node's 5-minute
/// [`MAX_MEMBER_CLOCK_SKEW_MS`] replay clamp).
const MAX_LOCAL_MEMBER_REPLAY_SKEW_MS: u64 =
    crate::database_author::MAX_MEMBER_CLIENT_FUTURE_SKEW_MS - 30_000;

/// Current wall-clock ceiling for remote timestamps replayed on a non-owner member node.
pub(in crate::log_sync::personal) fn local_member_replay_ceiling() -> u64 {
    crate::log_sync::chain_grant::now_ms().saturating_add(MAX_LOCAL_MEMBER_REPLAY_SKEW_MS)
}

/// Clamp a remote member's ordering timestamp against local wall clock time (5 minutes).
pub(in crate::log_sync::personal) fn clamp_member_order(order_ms: u64) -> u64 {
    let ceiling = crate::log_sync::chain_grant::now_ms().saturating_add(MAX_MEMBER_CLOCK_SKEW_MS);
    order_ms.min(ceiling)
}

/// Ordering timestamp passed to `observe_replay_time`:
/// - On a non-owner member node, every remote entry (including owner entries) is clamped 30
///   seconds below [`crate::database_author::MAX_MEMBER_CLIENT_FUTURE_SKEW_MS`] so an owner with
///   a fast clock cannot pull the member's signing clock past its 4-minute pre-spool future-skew
///   guard (which keeps member entries within the owner node's 5-minute replay clock-skew clamp).
/// - On an owner node, owner entries are trusted as-is while non-owner member entries are clamped
///   to wall clock + 5 minutes ([`clamp_member_order`]).
pub(super) fn observed_order(ctx: &Ctx<'_>, signer: mutation_log::NodeKey, order_ms: u64) -> u64 {
    if !ctx.may(mutation_log::Operation::DepositSegment) {
        order_ms.min(local_member_replay_ceiling())
    } else if signer == ctx.owner_key() {
        order_ms
    } else {
        clamp_member_order(order_ms)
    }
}

/// Ordering timestamp for a `ReplayStamp`, applying the same local-member and remote-member
/// clock-skew bounds as [`observed_order`].
pub(in crate::log_sync::personal) fn observed_stamp_order(
    ctx: &Ctx<'_>,
    stamp: &ReplayStamp,
) -> u64 {
    if !ctx.may(mutation_log::Operation::DepositSegment) {
        stamp.time_ms.min(local_member_replay_ceiling())
    } else if stamp.signer == ctx.owner_hex {
        stamp.time_ms
    } else {
        clamp_member_order(stamp.time_ms)
    }
}

/// Classify a store error from applying a remote record entry: return an invalid-entry
/// reason when the entry itself is malformed so only the offending stream freezes, and
/// `None` for local storage, I/O, or transient errors.
pub(super) fn invalid_record_error(error: &SchemaError, by_member: bool) -> Option<&'static str> {
    match error {
        SchemaError::RecordTooLarge { .. } => {
            Some("a record write exceeds the store record size limit")
        }
        SchemaError::InvalidField(_) if by_member => {
            Some("a member's record carries an invalid field")
        }
        SchemaError::InvalidData(msg) if by_member && is_invalid_member_record_msg(msg) => {
            Some("a member's record write is invalid")
        }
        _ => None,
    }
}

fn is_invalid_member_record_msg(msg: &str) -> bool {
    let trimmed = msg.strip_prefix("Invalid operation: ").unwrap_or(msg);
    trimmed.starts_with("the record write is refused:")
        || trimmed.starts_with("a mutation requires a stable id")
        || trimmed.starts_with("a deletion carries keys")
        || trimmed.starts_with("a file clear cannot carry")
        || trimmed.starts_with("an inline file marker has an invalid digest, label or size")
        || trimmed.starts_with("a record file marker requires a lowercase SHA-256")
        || trimmed.starts_with("the inline file has an invalid marker, size or encoding")
        || trimmed.starts_with("the encoded inline file exceeds its stored bound")
        || trimmed.starts_with("encode inline file:")
}

/// Put the file bytes of a record write into the mutation. Returns an invalid-entry
/// reason when the sealed blob does not open or does not match the signed marker;
/// returns `Err` only for local disk or store failures.
pub(in crate::log_sync::personal) fn prepare(
    ctx: &Ctx<'_>,
    change: &mut RecordChange,
    header: &EntryHeader,
    blob: Option<&Path>,
) -> Result<Option<&'static str>, String> {
    if let Some(InlineWrite::Put(inline)) = &change.inline {
        if fold_db::record_value::encode_inline_file(inline).is_err() {
            return Ok(Some("the inline file of a record is invalid"));
        }
    }
    if change.mutation.missing_notice && matches!(change.file, RecordFile::Put(_)) {
        if header.signer != ctx.owner_key() {
            return Ok(Some("only an owner can repair a file"));
        }
        super::super::attachment_missing::protect_repair(ctx)?;
    }
    match &change.file {
        RecordFile::Keep => {}
        RecordFile::Clear => change.mutation.file_write = Some(FileWrite::Clear),
        RecordFile::Missing(marker) => {
            if header.signer != ctx.owner_key() || !marker.missing || blob.is_some() {
                return Ok(Some(
                    "only an owner can mark a file unavailable without a blob",
                ));
            }
            change.mutation.file = Some(marker.clone());
            super::super::attachment_links::protect_missing(ctx)?;
            change.mutation.file_write = Some(FileWrite::Missing);
        }
        // A verified remote file already has a store-issued replay capability.
        RecordFile::Put(marker)
            if blob.is_none()
                && change.mutation.file.as_ref() == Some(marker)
                && matches!(change.mutation.file_write, Some(FileWrite::Deferred(_))) => {}
        RecordFile::Put(marker) if change.chunks.is_some() => {
            let marker = marker.clone();
            if let Some(reason) =
                super::prepare_chunked::prepare_chunked(ctx, header, change, &marker, blob)?
            {
                return Ok(Some(reason));
            }
        }
        RecordFile::Put(marker) => {
            let path = blob.ok_or_else(|| "a fetched record file is missing on disk".to_owned())?;
            let sealed = std::fs::read(path)
                .map_err(|error| format!("cannot read a fetched record file: {error}"))?;
            let Some(plain) = ctx.sealer.open(header, &sealed) else {
                return Ok(Some("a record file blob does not open"));
            };
            if !files::is_file_of(&plain, marker) {
                return Ok(Some("the file of a record does not match its entry"));
            }
            let write = ctx
                .store
                .db_ops()
                .records()
                .seal_record_file(&plain, marker.name.clone(), marker.media_type.clone())
                .map_err(|error| format!("a record file could not be sealed: {error}"))?;
            drop(plain);
            if !matches!(&write, FileWrite::Put(sealed) if sealed.marker() == marker) {
                return Ok(Some("the file marker of a record is not canonical"));
            }
            let native = write
                .sealed_row()
                .ok_or("the prepared file has no native row")?;
            super::super::attachment_cache::received(ctx, header, change, &sealed, native)?;
            change.mutation.file = Some(marker.clone());
            change.mutation.file_write = Some(write);
        }
    }
    if let Some(inline) = change.inline.take() {
        change.mutation.inline_write = Some(inline);
    }
    Ok(None)
}

/// The hash of an entry as the head row names it.
pub(in crate::log_sync::personal) fn head_of(
    header: &EntryHeader,
    hash: &EntryId,
) -> ReplayStreamHead {
    ReplayStreamHead {
        seq: header.seq,
        hash: hash.to_hex(),
        time_ms: header.time_ms,
        paused: false,
    }
}
