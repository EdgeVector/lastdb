//! What one pass of the sweep reads: the manifest of the newest snapshot, the entries after its
//! positions, and what the relay then holds.

use std::collections::{BTreeMap, BTreeSet};

use mutation_log::{
    entry_hash, named_blobs, verify_entry_signature, EntryHash, Hex32, SignedEntry, SnapshotBody,
    StreamHead, StreamKind,
};

use super::snapshot_manifest::Manifest;
use super::snapshot_restore::fetch_manifest;
use super::snapshot_state::SNAPSHOT;
use super::Ctx;
use crate::host::cloud_sync::ReclaimStatus;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// Items (`ReadItem::Entry` or `ReadItem::Segment`) requested per `log.read` page during a sweep.
const PAGE: u32 = 16;
/// Empty cursor pages tolerated in a row before treating `log.read` as stalled.
const MAX_EMPTY_PAGES: u32 = 64;

/// The entries after the positions of a snapshot.
pub(super) struct Tail {
    /// The digests they name.
    named: BTreeSet<String>,
    entries: u64,
    entry_bytes: u64,
    /// The hash of the snapshot entry that the tail follows.
    snapshot_hash: EntryHash,
    /// For each stream, the last entry read and its hash, so that a later pass of the same sweep
    /// reads only the entries appended since.
    read_to: BTreeMap<String, Position>,
}

/// The last entry read of a stream, and the hash the next entry chains to.
type Position = (u64, Option<EntryHash>);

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
        &snapshot.manifest_sha256.to_hex(),
        snapshot.manifest_bytes,
    )
    .await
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
    let frozen = frozen_member_heads(ctx, fence_members, streams).await?;
    let mut tail = previous
        .filter(|tail| tail.snapshot_hash == snapshot_head.entry_hash)
        .unwrap_or_else(|| Tail {
            named: BTreeSet::new(),
            entries: 0,
            entry_bytes: 0,
            snapshot_hash: snapshot_head.entry_hash,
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
        if !fence_members && stream.writer != ctx.publisher_hex {
            continue;
        }
        let row = stream.row();
        let at = resume.get(&row).copied();
        let cap = frozen.get(&row).map(|(seq, hash)| (*seq, hash.as_str()));
        if !reader.read_stream(stream, at, cap).await? {
            return Ok(None);
        }
    }
    Ok(Some(reader.tail))
}

async fn frozen_member_heads(
    ctx: &Ctx<'_>,
    fence_members: bool,
    streams: &[RelayStream],
) -> Result<BTreeMap<String, (u64, String)>, String> {
    let names: Vec<String> = streams
        .iter()
        .filter(|s| fence_members && s.writer != ctx.publisher_hex)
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
            held.frozen.then_some((name, (held.seq, held.hash)))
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

fn check_stream_coverage(
    ctx: &Ctx<'_>,
    fence_members: bool,
    streams: &[RelayStream],
    snapshot: &SnapshotBody,
) -> Result<(), String> {
    let publisher = ctx.birth_entry.header().node_key;
    let mut seen_streams = BTreeSet::new();
    for stream in streams {
        if !seen_streams.insert((&stream.writer, &stream.device_id)) {
            return Err("the relay listed a device stream more than once".into());
        }
    }
    for at in snapshot.through.iter().filter(|at| at.writer_seq > 0) {
        let id = at.stream_id(publisher);
        if !fence_members && id.node_key != publisher {
            continue;
        }
        let hex = id.device_id.to_hex();
        let covered = streams.iter().any(|stream| {
            stream.is(&id.node_key.to_hex(), &hex) && stream.head_seq >= at.writer_seq
        });
        if !covered {
            return Err(format!(
                "the relay lacks stream {hex} through entry {} that the newest snapshot covers",
                at.writer_seq
            ));
        }
    }
    Ok(())
}

fn check_position(stream: &RelayStream, at: Position, source: &str) -> Result<Position, String> {
    let (position, prev) = at;
    if position > stream.head_seq {
        return Err(format!(
            "the relay holds stream {} through entry {} only, below entry {position} from {source}",
            stream.device_id, stream.head_seq
        ));
    }
    if position > 0
        && position == stream.head_seq
        && prev.is_some_and(|hash| hash.to_hex() != stream.head_hash)
    {
        return Err(format!(
            "stream {} at entry {position} does not match {source}",
            stream.device_id
        ));
    }
    Ok(at)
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
        let at = if stream.is(&self.ctx.publisher_hex, &self.ctx.snapshot_device_hex) {
            let pos = stream.head_seq.saturating_sub(1);
            (pos, (pos == 0).then_some(EntryHash::ZERO))
        } else {
            match self.snapshot.through.iter().find(|at| {
                let id = at.stream_id(self.ctx.birth_entry.header().node_key);
                stream.is(&id.node_key.to_hex(), &id.device_id.to_hex()) && at.writer_seq > 0
            }) {
                Some(at) => (at.writer_seq, Some(at.entry_hash)),
                None => (0, Some(EntryHash::ZERO)),
            }
        };
        check_position(stream, at, "the newest snapshot")
    }

    async fn read_stream(
        &mut self,
        stream: &RelayStream,
        at: Option<Position>,
        frozen: Option<(u64, &str)>,
    ) -> Result<bool, String> {
        let (position, mut expected_prev) = match at {
            Some(at) => check_position(stream, at, "the entry this sweep read")?,
            None => self.start_for(stream)?,
        };
        let stop = frozen.map_or(stream.head_seq, |(seq, _)| stream.head_seq.min(seq));
        let mut next = position + 1;
        let mut cursor: Option<String> = None;
        let mut empty_pages: u32 = 0;
        while next <= stop {
            let want = (stop - next + 1).min(u64::from(PAGE)) as u32;
            let page = tokio::select! {
                biased;
                () = snapshot_requested(self.ctx) => return Ok(false),
                result = self.client.read_page(
                    &self.ctx.database_id,
                    &stream.writer,
                    Some(&stream.device_id),
                    next,
                    cursor.as_deref(),
                    want,
                ) => result?,
            };
            // A segment's blob is needed while its item is stored, like a file an entry names.
            self.tail.named.extend(page.segments);
            let (entries, next_cursor) = (page.entries, page.cursor);
            if entries.is_empty() {
                if let Some(advance) = next_cursor.filter(|c| {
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
            for item in entries {
                if next > stop {
                    break;
                }
                let hash = self.verify_entry(stream, next, expected_prev, &item.entry, frozen)?;
                expected_prev = Some(hash);
                if !matches!(
                    &item.entry,
                    SignedEntry::Data { body, .. } if body.stream == StreamKind::Proposal
                ) {
                    self.tail
                        .named
                        .extend(named_blobs(&item.entry).iter().map(Hex32::to_hex));
                }
                self.tail.entries = self.tail.entries.saturating_add(1);
                self.tail.entry_bytes = self.tail.entry_bytes.saturating_add(item.inline_bytes);
                next += 1;
            }
        }
        self.tail
            .read_to
            .insert(stream.row(), (next - 1, expected_prev));
        Ok(true)
    }

    fn verify_entry(
        &self,
        stream: &RelayStream,
        next: u64,
        expected_prev: Option<EntryHash>,
        entry: &SignedEntry,
        frozen: Option<(u64, &str)>,
    ) -> Result<EntryHash, String> {
        let header = entry.header();
        if header.database_id != self.ctx.database
            || header.node_key.to_hex() != stream.writer
            || header.device_id.to_hex() != stream.device_id
            || header.writer_seq != next
        {
            return Err(format!(
                "the relay returned another entry than entry {next}"
            ));
        }
        if (next == 1) != (header.prev_hash == EntryHash::ZERO)
            || expected_prev.is_some_and(|prev| header.prev_hash != prev)
        {
            return Err(format!(
                "entry {next} of stream {} does not chain to its predecessor",
                stream.device_id
            ));
        }
        verify_entry_signature(entry)
            .map_err(|error| format!("entry {next} of stream {}: {error}", stream.device_id))?;
        let hash = entry_hash(entry).map_err(|error| error.to_string())?;
        if stream.is(&self.ctx.publisher_hex, &self.ctx.snapshot_device_hex)
            && next == self.snapshot_head.writer_seq
            && hash != self.snapshot_head.entry_hash
        {
            return Err("the snapshot entry changed from the verified head".into());
        }
        if frozen.is_some_and(|(seq, want)| seq > 0 && next == seq && hash.to_hex() != want) {
            return Err(format!(
                "entry {next} of stream {} does not match its frozen head hash",
                stream.device_id
            ));
        }
        if next == stream.head_seq && hash.to_hex() != stream.head_hash {
            return Err(format!(
                "entry {next} of stream {} does not match its listed head hash",
                stream.device_id
            ));
        }
        Ok(hash)
    }
}

/// What one pass saw: the newest snapshot, the entries after it, and the listing of the relay.
pub(super) struct Seen<'a> {
    pub(super) snapshot_seq: u64,
    pub(super) manifest_sha256: String,
    pub(super) manifest_bytes: u64,
    /// The files of the manifest, one for each digest, with their length.
    pub(super) files: BTreeMap<&'a str, u64>,
    pub(super) list: &'a Manifest,
    pub(super) tail: &'a Tail,
    pub(super) listed: &'a BTreeMap<String, u64>,
}

impl Seen<'_> {
    /// True when the snapshot or an entry after it names `digest`.
    pub(super) fn needs(&self, digest: &str) -> bool {
        digest == self.manifest_sha256
            || self.files.contains_key(digest)
            || self.tail.named.contains(digest)
    }

    /// What the relay holds, for a pass that found nothing to drop.
    pub(super) fn status(&self) -> ReclaimStatus {
        // The files the entries name and the snapshot does not, with their length on the relay.
        let named: Vec<Option<u64>> = self
            .tail
            .named
            .iter()
            .filter(|digest| {
                **digest != self.manifest_sha256 && !self.files.contains_key(digest.as_str())
            })
            .map(|digest| self.listed.get(digest).copied())
            .collect();
        let missing = named.iter().filter(|held| held.is_none()).count();
        ReclaimStatus {
            swept_at_ms: Some(fold_db::clock::unix_millis()),
            snapshot_seq: Some(self.snapshot_seq),
            snapshot_files: Some(self.list.files.len() as u64),
            snapshot_bytes: Some(self.list.bytes()),
            snapshot_blobs: Some(self.files.len() as u64),
            snapshot_blob_bytes: Some(self.files.values().copied().fold(0, u64::saturating_add)),
            manifest_bytes: Some(self.manifest_bytes),
            named_files: Some(named.len() as u64),
            named_bytes: Some(named.iter().flatten().copied().fold(0, u64::saturating_add)),
            missing_files: Some(missing as u64),
            entries: Some(self.tail.entries),
            entry_bytes: Some(self.tail.entry_bytes),
            cloud_files: Some(self.listed.len() as u64),
            cloud_bytes: Some(self.listed.values().copied().fold(0, u64::saturating_add)),
            dropped_files: None,
            released_bytes: None,
            message: None,
        }
    }
}
