//! The relay side of a snapshot: the positions of a cut and the signed `snapshot` entry.

use mutation_log::{
    author_snapshot, AuthorCtx, DatabaseId, DeviceId, EntryHash, Hex32, NodeKey, SignedEntry,
    SnapshotBody, SnapshotThrough, StreamHead, LAMPORT_LIMIT,
};

use super::snapshot_manifest::MANIFEST_LIMIT;
use super::Ctx;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// Expected owner, stream, and birth citation of a personal snapshot stream.
pub(super) struct SnapshotStream<'a> {
    pub(super) database_id: &'a str,
    pub(super) database: DatabaseId,
    pub(super) node_hex: &'a str,
    pub(super) node_key: NodeKey,
    pub(super) device: DeviceId,
    pub(super) device_hex: &'a str,
    pub(super) birth_hash: EntryHash,
}

impl<'a> SnapshotStream<'a> {
    pub(super) fn from_ctx(ctx: &'a Ctx<'_>) -> Self {
        Self {
            database_id: &ctx.database_id,
            database: ctx.database,
            node_hex: &ctx.publisher_hex,
            node_key: ctx.birth_entry.header().node_key,
            device: ctx.snapshot_device,
            device_hex: &ctx.snapshot_device_hex,
            birth_hash: ctx.birth_hash,
        }
    }
}

/// Verified newest `snapshot` entry on the relay's snapshot stream.
pub(super) struct VerifiedSnapshot {
    pub(super) head: StreamHead,
    pub(super) body: SnapshotBody,
    pub(super) authored_at_ms: u64,
}

/// The signed stream positions represented in the frozen store. The birth stream is not among
/// them: every store keeps its head row (`cited::keep_birth`), a sweep never drops the birth,
/// and a snapshot covers what a sweep may drop.
pub(super) fn through_of(
    ctx: &Ctx<'_>,
    heads: &[(
        String,
        fold_db::fold_db_core::mutation_manager::ReplayStreamHead,
    )],
) -> Result<Vec<SnapshotThrough>, String> {
    let publisher = ctx.birth_entry.header().node_key;
    let mut through = Vec::new();
    for (stream, head) in heads {
        let (writer, device) = stream.split_once(':').ok_or("invalid stream head key")?;
        if head.seq == 0 || (writer == ctx.publisher_hex && device == ctx.birth_device_hex) {
            continue;
        }
        let writer = NodeKey::from_hex(writer).map_err(|_| "a stream head row has a bad signer")?;
        let stream = mutation_log::StreamId {
            node_key: writer,
            device_id: DeviceId::from_hex(device)
                .map_err(|_| "a stream head row has a bad device")?,
        };
        let hash =
            EntryHash::from_hex(&head.hash).map_err(|_| "a stream head row has a bad hash")?;
        through.push(SnapshotThrough::new(
            publisher, stream, head.seq, hash, head.order,
        ));
    }
    through.sort_by_key(|position| position.stream_id(publisher));
    Ok(through)
}

/// Total entries applied across all streams (owner and member, excluding the birth
/// stream) since the last snapshot's `through` positions (falling back to `last_own_seq`
/// for this device's own stream if absent from `through`).
pub(super) async fn entries_since(
    ctx: &Ctx<'_>,
    through: &[SnapshotThrough],
    last_own_seq: u64,
) -> Result<u64, String> {
    let heads = ctx
        .runtime
        .stream_head_rows()
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    let publisher = ctx.owner_key();
    let birth_stream = format!("{}:{}", ctx.publisher_hex, ctx.birth_device_hex);
    let covered: std::collections::HashMap<String, u64> = through
        .iter()
        .map(|position| {
            let stream = position.stream_id(publisher);
            (
                format!("{}:{}", stream.node_key.to_hex(), stream.device_id.to_hex()),
                position.writer_seq,
            )
        })
        .collect();
    Ok(heads
        .into_iter()
        .filter(|(stream, _)| *stream != birth_stream)
        .fold(0u64, |total, (stream, head)| {
            let prev = covered.get(&stream).copied().unwrap_or_else(|| {
                if stream == ctx.own_stream {
                    last_own_seq
                } else {
                    0
                }
            });
            total.saturating_add(head.seq.saturating_sub(prev))
        }))
}

/// Refuse an initial (`through = []`) snapshot when the relay already holds device entries or a
/// snapshot that covers any stream. A retry of this device's own initial snapshot (only `birth`
/// and at most a `through = []` snapshot entry) is allowed.
pub(super) async fn require_empty_for_first(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<(), String> {
    let has_data_stream = streams.iter().any(|stream| {
        stream.head_seq > 0
            && !stream.is(&ctx.publisher_hex, &ctx.birth_device_hex)
            && !stream.is(&ctx.publisher_hex, &ctx.snapshot_device_hex)
    });
    if has_data_stream {
        return Err(
            "cannot publish an initial snapshot: the relay already holds device streams for this personal database".into(),
        );
    }
    if let Some((_, previous)) = snapshot_head(ctx, client, streams).await? {
        if !previous.through.is_empty() {
            return Err(
                "cannot publish an initial snapshot: the relay already holds a snapshot covering device streams".into(),
            );
        }
    }
    Ok(())
}

/// Read and verify the newest `snapshot` entry on `stream` against `streams`.
pub(super) async fn read_verified_head(
    stream: &SnapshotStream<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<Option<VerifiedSnapshot>, String> {
    let Some(listed) = streams
        .iter()
        .find(|item| item.is(stream.node_hex, stream.device_hex) && item.head_seq > 0)
    else {
        return Ok(None);
    };
    let (entries, _) = client
        .read(
            stream.database_id,
            stream.node_hex,
            Some(stream.device_hex),
            listed.head_seq,
            None,
            1,
        )
        .await?;
    let entry = entries
        .first()
        .ok_or("the relay lacks the head of the snapshot stream")?;
    let hash = entry.id();
    // A snapshot entry of a newer LastDB: install nothing and say which LastDB it needs.
    if let Some(needs) = entry.needs_newer() {
        return Err(format!(
            "the newest snapshot needs LastDB {needs} or newer; this is {}",
            mutation_log::THIS_BUILD
        ));
    }
    if let Some(label) = entry.not_understood_label() {
        return Err(format!(
            "the newest snapshot is a {label} entry, which this LastDB ({}) does not know; it \
             needs a newer LastDB",
            mutation_log::THIS_BUILD
        ));
    }
    let SignedEntry::Snapshot { header, body, .. } = entry else {
        return Err("the head of the snapshot stream is not a snapshot entry".into());
    };
    if header.writer_seq != listed.head_seq || hash.to_hex() != listed.head_hash {
        return Err("the head of the snapshot stream differs from the listing".into());
    }
    let valid = header.node_key == stream.node_key
        && header.database_id == stream.database
        && header.device_id == stream.device
        && (listed.head_seq == 1) == (header.prev_hash == EntryHash::ZERO)
        && header.seen_heads == [stream.birth_hash]
        && header.time < LAMPORT_LIMIT
        && body.manifest_bytes > 0
        && body.manifest_bytes <= MANIFEST_LIMIT;
    if !valid {
        return Err(
            "the head of the snapshot stream is not a valid owner entry of this stream".into(),
        );
    }
    Ok(Some(VerifiedSnapshot {
        head: StreamHead {
            entry_hash: hash,
            writer_seq: listed.head_seq,
            lamport: header.time,
        },
        body: body.clone(),
        authored_at_ms: header.time,
    }))
}

/// The head of the snapshot stream on the relay, with the order value and the body of its entry:
/// the newest snapshot.
pub(super) async fn snapshot_head(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<Option<(StreamHead, SnapshotBody)>, String> {
    Ok(
        read_verified_head(&SnapshotStream::from_ctx(ctx), client, streams)
            .await?
            .map(|verified| (verified.head, verified.body)),
    )
}

/// Ensure `through` covers every stream position of the relay's current snapshot head.
pub(super) async fn require_covers_latest(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    through: &[SnapshotThrough],
) -> Result<Option<StreamHead>, String> {
    let Some((head, previous)) = snapshot_head(ctx, client, streams).await? else {
        return Ok(None);
    };
    for prev in &previous.through {
        let covered = through
            .iter()
            .any(|pos| pos.covers(prev, ctx.birth_entry.header().node_key));
        if !covered {
            return Err(
                "another device published a newer snapshot; catch up before taking a snapshot"
                    .into(),
            );
        }
    }
    Ok(Some(head))
}

/// Sign the `snapshot` entry as the next entry of the snapshot stream.
async fn sign(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    manifest_sha256: &str,
    manifest_bytes: u64,
    through: &[SnapshotThrough],
) -> Result<SignedEntry, String> {
    let head = require_covers_latest(ctx, client, streams, through).await?;
    // The order value of the entry is above every position it covers and above the
    // previous snapshot entry, so a reader sees it as made after them.
    let floor = through
        .iter()
        .map(|position| position.order)
        .max()
        .unwrap_or(0)
        .saturating_add(1)
        .max(head.as_ref().map_or(0, |h| h.lamport.saturating_add(1)));
    let author = AuthorCtx {
        database_id: ctx.database,
        node_key: ctx.identity.node_key,
        device_id: ctx.snapshot_device,
        stream_head: head,
        seen_heads: vec![ctx.birth_hash],
        seen_lamports: vec![ctx.birth.position.lamport],
        authored_at_ms: fold_db::clock::unix_millis().max(floor),
    };
    let body = SnapshotBody {
        manifest_sha256: Hex32::from_hex(manifest_sha256).map_err(|_| "manifest digest")?,
        manifest_bytes,
        through: through.to_vec(),
    };
    author_snapshot(&author, &ctx.identity.signing_key, body).map_err(|error| error.to_string())
}

/// Sign the `snapshot` entry for `manifest` `(digest, length)` and append it, marking
/// `snapshot-unverified` before sending so an uncertain failure still triggers re-verification.
pub(super) async fn append_snapshot(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    first: bool,
    manifest: (&str, u64),
    through: &[SnapshotThrough],
) -> Result<SignedEntry, String> {
    let streams = super::list_streams(ctx, client).await?.unwrap_or_default();
    if first {
        require_empty_for_first(ctx, client, &streams).await?;
    }
    let entry = sign(ctx, client, &streams, manifest.0, manifest.1, through).await?;
    super::snapshot_state::mark_unverified(ctx)?;
    let stored = match client
        .append(&ctx.database_id, std::slice::from_ref(&entry))
        .await
    {
        Ok(stored) => stored,
        Err(error) => {
            if super::snapshot_upload::definitive_append_rejection(&error) {
                super::snapshot_state::clear_unverified(ctx);
            }
            return Err(error);
        }
    };
    if stored.0 + stored.1 != 1 {
        return Err("the relay did not take the snapshot entry".into());
    }
    Ok(entry)
}
