//! What one pass of the sweep reads: the manifest of the newest snapshot, the entries after its
//! positions, and what the relay then holds.

use std::collections::{BTreeMap, BTreeSet};

use mutation_log::{
    named_blobs, EntryId, Hex32, SealOpener, SignedEntry, SnapshotBody, StreamHead, StreamKind,
};

use super::attachment_index;
use super::snapshot_manifest::Manifest;
use super::snapshot_restore::fetch_manifest;
use super::snapshot_state::SNAPSHOT;
pub(super) use super::sweep_verify::Seen;
use super::sweep_verify::{
    check_position, check_stream_coverage, verify_entry, EntryCheck, Position,
};
use super::Ctx;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// Items (`ReadItem::Entry` or `ReadItem::Segment`) requested per `log.read` page during a sweep.
const PAGE: u32 = 16;
/// Empty cursor pages tolerated in a row before treating `log.read` as stalled.
const MAX_EMPTY_PAGES: u32 = 64;

/// The entries after the positions of a snapshot.
pub(super) struct Tail {
    /// The digests they name.
    pub(super) named: BTreeSet<String>,
    pub(super) entries: u64,
    pub(super) entry_bytes: u64,
    /// The hash of the snapshot entry that the tail follows.
    snapshot_hash: EntryId,
    /// For each stream, the last entry read and its hash, so that a later pass of the same sweep
    /// reads only the entries appended since.
    read_to: BTreeMap<String, Position>,
}

/// The manifest that the newest snapshot entry names, fetched from the relay and checked
/// against the digest and the length in the entry.
pub(super) async fn manifest_of(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    snapshot: &SnapshotBody,
) -> Result<Manifest, String> {
    fetch_manifest(
        client,
        &ctx.database_id,
        &snapshot.manifest_blob_id.to_hex(),
        snapshot.manifest_bytes,
    )
    .await
}

/// A listing cannot prove that the index opens and accounts for every file.
/// Verify the current snapshot before retiring any history. This reads the
/// index only, without downloading the referenced attachments.
pub(super) async fn verify_attachments(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    list: &Manifest,
) -> Result<BTreeSet<String>, String> {
    if list.version == attachment_index::VERSION {
        let rows = attachment_index::read(client, &ctx.database_id, ctx.sealer.content_key(), list)
            .await?;
        return Ok(rows
            .into_iter()
            .filter_map(|row| row.source.file_name)
            .collect());
    }
    Ok(BTreeSet::new())
}

/// Read from the relay every entry after the positions of `snapshot`, up to the listed heads,
/// and the snapshot entry itself. Every entry is verified by signature and hash chain before the
/// sweep trusts what it names.
///
/// `previous` is the tail an earlier pass of the same sweep read. When it follows the same
/// snapshot entry, the read goes on from where it ended: a stream only grows after the snapshot,
/// so the entries it read are still the entries the relay holds. Without this, each pass read the
/// whole tail again; after an old snapshot that is thousands of segments for every pass, and the
/// sync turn waited for all of them before it sent anything.
pub(super) async fn read_tail(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    target: (&[RelayStream], &StreamHead, &SnapshotBody, bool),
    previous: Option<Tail>,
) -> Result<Option<Tail>, String> {
    let (streams, snapshot_head, snapshot, fence_members) = target;
    check_stream_coverage(ctx, fence_members, streams, snapshot)?;
    let paused = paused_member_heads(ctx, fence_members, streams).await?;
    let mut tail = previous
        .filter(|tail| tail.snapshot_hash == snapshot_head.entry_id)
        .unwrap_or_else(|| Tail {
            named: BTreeSet::new(),
            entries: 0,
            entry_bytes: 0,
            snapshot_hash: snapshot_head.entry_id,
            read_to: BTreeMap::new(),
        });
    let resume = std::mem::take(&mut tail.read_to);
    let mut reader = TailReader {
        ctx,
        client,
        snapshot_head,
        snapshot,
        tail,
    };
    for stream in streams {
        if !fence_members && stream.writer != ctx.owner_hex {
            continue;
        }
        let row = stream.row();
        let at = resume.get(&row).copied();
        let cap = paused.get(&row).map(|(seq, hash)| (*seq, hash.as_str()));
        if !reader.read_stream(stream, at, cap).await? {
            return Ok(None);
        }
    }
    Ok(Some(reader.tail))
}

async fn paused_member_heads(
    ctx: &Ctx<'_>,
    fence_members: bool,
    streams: &[RelayStream],
) -> Result<BTreeMap<String, (u64, String)>, String> {
    let names: Vec<String> = streams
        .iter()
        .filter(|s| fence_members && s.writer != ctx.owner_hex)
        .map(RelayStream::row)
        .collect();
    if names.is_empty() {
        return Ok(BTreeMap::new());
    }
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|e| format!("the stream heads could not be read: {e}"))?;
    Ok(names
        .into_iter()
        .zip(heads)
        .filter_map(|(name, head)| {
            let held = head?;
            held.paused.then_some((name, (held.seq, held.hash)))
        })
        .collect())
}

/// Only the read-only tail fetch is interruptible. A fenced trim or drop is
/// allowed to finish; no partially read tail is ever used to delete files.
async fn snapshot_requested(ctx: &Ctx<'_>) {
    loop {
        if SNAPSHOT.waiting(&ctx.host.home, &ctx.database_id).is_some() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

struct TailReader<'a, 'b> {
    ctx: &'a Ctx<'b>,
    client: &'a RelayClient,
    snapshot_head: &'a StreamHead,
    snapshot: &'a SnapshotBody,
    tail: Tail,
}

impl TailReader<'_, '_> {
    fn start_for(&self, stream: &RelayStream) -> Result<Position, String> {
        let at = if stream.is(&self.ctx.owner_hex, &self.ctx.snapshot_device_hex) {
            let seq = stream.head_seq.saturating_sub(1);
            Position {
                seq,
                hash: (seq == 0).then_some(EntryId::ZERO),
                time: None,
            }
        } else {
            match self.snapshot.through.iter().find(|at| {
                let id = at.stream_id(self.ctx.creation_entry.header().signer);
                stream.is(&id.signer.to_hex(), &id.stream.to_hex()) && at.seq > 0
            }) {
                Some(at) => Position {
                    seq: at.seq,
                    hash: Some(at.entry_id),
                    time: Some(at.time),
                },
                None => Position {
                    seq: 0,
                    hash: Some(EntryId::ZERO),
                    time: Some(0),
                },
            }
        };
        check_position(stream, at, "the newest snapshot")
    }

    async fn read_stream(
        &mut self,
        stream: &RelayStream,
        at: Option<Position>,
        paused: Option<(u64, &str)>,
    ) -> Result<bool, String> {
        let mut pos = match at {
            Some(at) => check_position(stream, at, "the entry this sweep read")?,
            None => self.start_for(stream)?,
        };
        if paused.is_some_and(|(seq, _)| seq < stream.head_seq) {
            return Err(format!(
                "stream {} is paused below its relay head; cleanup cannot read its tail",
                stream.row()
            ));
        }
        let stop = paused.map_or(stream.head_seq, |(seq, _)| stream.head_seq.min(seq));
        let mut cursor: Option<String> = None;
        let mut empty_pages: u32 = 0;
        while pos.seq < stop {
            let next = pos.seq + 1;
            let want = (stop - pos.seq).min(u64::from(PAGE)) as u32;
            let page = tokio::select! {
                biased;
                () = snapshot_requested(self.ctx) => return Ok(false),
                result = self.client.read_page(
                    &self.ctx.database_id,
                    &stream.writer,
                    Some(&stream.stream),
                    next,
                    cursor.as_deref(),
                    want,
                ) => result?,
            };
            // A segment's blob is needed while its item is stored, like a file an entry names.
            if page.unsupported || page.omitted_unknown {
                return Err(format!(
                    "stream {} contains an unreadable segment or entry",
                    stream.row()
                ));
            }
            self.tail
                .named
                .extend(page.segments.into_iter().map(|(_, digest)| digest));
            self.tail.named.extend(page.omitted_named);
            if page.entries.is_empty() {
                if let Some(advance) = page.cursor.filter(|c| {
                    !c.is_empty()
                        && cursor.as_deref() != Some(c.as_str())
                        && empty_pages < MAX_EMPTY_PAGES
                }) {
                    empty_pages += 1;
                    cursor = Some(advance);
                    continue;
                }
                return Err(format!(
                    "the relay returned no entry {next} of a stream whose head is {}",
                    stream.head_seq
                ));
            }
            cursor = None;
            empty_pages = 0;
            self.record_page(stream, &page.entries, stop, &mut pos, paused)?;
        }
        self.tail.read_to.insert(stream.row(), pos);
        Ok(true)
    }

    /// Verify and account one page of entries. An invalid member also stops cleanup.
    fn record_page(
        &mut self,
        stream: &RelayStream,
        entries: &[crate::log_sync::relay::ReadEntry],
        stop: u64,
        pos: &mut Position,
        paused: Option<(u64, &str)>,
    ) -> Result<(), String> {
        for item in entries {
            if pos.seq >= stop {
                break;
            }
            if item.entry.needs_newer().is_some() || item.entry.not_understood_label().is_some() {
                return Err(format!(
                    "stream {} contains an unreadable entry",
                    stream.row()
                ));
            }
            match verify_entry(
                self.ctx,
                self.snapshot_head,
                stream,
                *pos,
                &item.entry,
                paused,
            )? {
                EntryCheck::Valid { hash, time } => {
                    *pos = Position {
                        seq: pos.seq + 1,
                        hash: Some(hash),
                        time: Some(time),
                    };
                    if self.client.uses_hosted_log_put()
                        || !matches!(
                            &item.entry,
                            SignedEntry::Data { body, .. } if body.stream == StreamKind::Proposal
                        )
                    {
                        self.tail
                            .named
                            .extend(named_blobs(&item.entry).iter().map(Hex32::to_hex));
                        if let Some(extra) = transfer_chunk_digests(self.ctx, &item.entry) {
                            self.tail.named.extend(extra);
                        }
                    }
                    self.tail.entries = self.tail.entries.saturating_add(1);
                    self.tail.entry_bytes = self.tail.entry_bytes.saturating_add(item.inline_bytes);
                }
                EntryCheck::InvalidMember(reason) => {
                    return Err(format!(
                        "stream {} has an invalid entry: {reason}",
                        stream.row()
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Digests of sealed transfer chunk envelopes named inside a chunked data entry.
pub(super) fn transfer_chunk_digests(ctx: &Ctx<'_>, entry: &SignedEntry) -> Option<Vec<String>> {
    let SignedEntry::Data { header, body, .. } = entry else {
        return None;
    };
    if body.file.is_none() {
        return None;
    }
    let plain = ctx.sealer.open(header, &body.payload)?;
    let accepted = crate::accepted_body::parse(&plain).ok()?;
    let section = accepted.file.as_ref()?;
    let blobs = section.transfer_blobs.as_ref()?;
    Some(blobs.iter().cloned().collect())
}
