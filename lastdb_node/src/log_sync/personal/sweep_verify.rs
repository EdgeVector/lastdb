//! Verification and summary helpers for the sweep tail reader ([`super::sweep_view`]).

use std::collections::{BTreeMap, BTreeSet};

use mutation_log::{EntryId, SignedEntry, SnapshotBody, StreamHead, TIME_LIMIT};

use super::snapshot_manifest::Manifest;
use super::sweep_view::Tail;
use super::Ctx;
use crate::host::cloud_sync::SweepStatus;
use crate::log_sync::relay::StreamHead as RelayStream;

/// Last verified entry read of a stream, its hash and time order, and whether a member stream
/// stopped early at an invalid entry.
#[derive(Clone, Copy)]
pub(super) struct Position {
    pub(super) seq: u64,
    pub(super) hash: Option<EntryId>,
    pub(super) time: Option<u64>,
    pub(super) halted: bool,
}

/// Result of checking one entry read from the relay during a sweep tail scan.
pub(super) enum EntryCheck {
    /// Entry passed all integrity and signature checks.
    Valid { hash: EntryId, time: u64 },
    /// A non-owner member stream carried an invalid entry; stop reading that stream cleanly
    /// at its last valid predecessor without aborting the sweep.
    InvalidMember(String),
}

pub(super) fn check_stream_coverage(
    ctx: &Ctx<'_>,
    fence_members: bool,
    streams: &[RelayStream],
    snapshot: &SnapshotBody,
) -> Result<(), String> {
    let owner = ctx.creation_entry.header().signer;
    let mut seen_streams = BTreeSet::new();
    for stream in streams {
        if !seen_streams.insert((&stream.writer, &stream.stream)) {
            return Err("the relay listed a device stream more than once".into());
        }
    }
    for at in snapshot.through.iter().filter(|at| at.seq > 0) {
        let id = at.stream_id(owner);
        if !fence_members && id.signer != owner {
            continue;
        }
        let hex = id.stream.to_hex();
        let covered = streams
            .iter()
            .any(|stream| stream.is(&id.signer.to_hex(), &hex) && stream.head_seq >= at.seq);
        if !covered {
            return Err(format!(
                "the relay lacks stream {hex} through entry {} that the newest snapshot covers",
                at.seq
            ));
        }
    }
    Ok(())
}

pub(super) fn check_position(
    stream: &RelayStream,
    at: Position,
    source: &str,
) -> Result<Position, String> {
    if at.seq > stream.head_seq {
        return Err(format!(
            "the relay holds stream {} through entry {} only, below entry {} from {source}",
            stream.stream, stream.head_seq, at.seq
        ));
    }
    if at.seq > 0
        && at.seq == stream.head_seq
        && at
            .hash
            .is_some_and(|hash| hash.to_hex() != stream.head_entry_id)
    {
        return Err(format!(
            "stream {} at entry {} does not match {source}",
            stream.stream, at.seq
        ));
    }
    Ok(at)
}

fn reject_entry(is_member: bool, msg: String) -> Result<EntryCheck, String> {
    if is_member {
        Ok(EntryCheck::InvalidMember(msg))
    } else {
        Err(msg)
    }
}

pub(super) fn verify_entry(
    ctx: &Ctx<'_>,
    snapshot_head: &StreamHead,
    stream: &RelayStream,
    prev: Position,
    entry: &SignedEntry,
    paused: Option<(u64, &str)>,
) -> Result<EntryCheck, String> {
    let next = prev.seq + 1;
    let is_member = stream.writer != ctx.owner_hex;
    let header = entry.header();
    if header.signer.to_hex() != stream.writer
        || header.stream.to_hex() != stream.stream
        || header.seq != next
    {
        return Err(format!(
            "the relay returned another entry than entry {next}"
        ));
    }
    if header.database_id != ctx.database {
        return reject_entry(
            is_member,
            format!(
                "entry {next} of stream {} names another database",
                stream.stream
            ),
        );
    }
    if (next == 1) != (header.prev == EntryId::ZERO)
        || prev.hash.is_some_and(|hash| header.prev != hash)
    {
        return reject_entry(
            is_member,
            format!(
                "entry {next} of stream {} does not chain to its predecessor",
                stream.stream
            ),
        );
    }
    if header.time_ms == 0
        || header.time_ms >= TIME_LIMIT
        || prev.time.is_some_and(|last| header.time_ms <= last)
    {
        return reject_entry(
            is_member,
            format!(
                "entry {next} of stream {} carries a non-monotonic or out-of-range time",
                stream.stream
            ),
        );
    }
    let hash = entry.id();
    if stream.is(&ctx.owner_hex, &ctx.snapshot_device_hex)
        && next == snapshot_head.seq
        && hash != snapshot_head.entry_id
    {
        return Err("the snapshot entry changed from the verified head".into());
    }
    if paused.is_some_and(|(seq, want)| seq > 0 && next == seq && hash.to_hex() != want) {
        return Err(format!(
            "entry {next} of stream {} does not match its paused head hash",
            stream.stream
        ));
    }
    if next == stream.head_seq && hash.to_hex() != stream.head_entry_id {
        return Err(format!(
            "entry {next} of stream {} does not match its listed head hash",
            stream.stream
        ));
    }
    Ok(EntryCheck::Valid {
        hash,
        time: header.time_ms,
    })
}

/// What one pass saw: the newest snapshot, the entries after it, and the listing of the relay.
pub(super) struct Seen<'a> {
    pub(super) seq: u64,
    pub(super) manifest_blob_id: String,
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
        digest == self.manifest_blob_id
            || self.files.contains_key(digest)
            || self.tail.named.contains(digest)
    }

    /// What the relay holds, for a pass that found nothing to drop.
    pub(super) fn status(&self) -> SweepStatus {
        // The files the entries name and the snapshot does not, with their length on the relay.
        let named: Vec<Option<u64>> = self
            .tail
            .named
            .iter()
            .filter(|digest| {
                **digest != self.manifest_blob_id && !self.files.contains_key(digest.as_str())
            })
            .map(|digest| self.listed.get(digest).copied())
            .collect();
        let missing = named.iter().filter(|held| held.is_none()).count();
        SweepStatus {
            swept_at_ms: Some(fold_db::clock::unix_millis()),
            seq: Some(self.seq),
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
