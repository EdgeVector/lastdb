//! Verification and summary helpers for the sweep tail reader ([`super::reclaim_view`]).

use std::collections::{BTreeMap, BTreeSet};

use mutation_log::{
    entry_hash, verify_entry_signature, EntryHash, SignedEntry, SnapshotBody, StreamHead,
    LAMPORT_LIMIT,
};

use super::reclaim_view::Tail;
use super::snapshot_manifest::Manifest;
use super::Ctx;
use crate::host::cloud_sync::ReclaimStatus;
use crate::log_sync::relay::StreamHead as RelayStream;

/// Last verified entry read of a stream, its hash and lamport order, and whether a member stream
/// stopped early at an invalid entry.
#[derive(Clone, Copy)]
pub(super) struct Position {
    pub(super) seq: u64,
    pub(super) hash: Option<EntryHash>,
    pub(super) lamport: Option<u64>,
    pub(super) halted: bool,
}

/// Result of checking one entry read from the relay during a sweep tail scan.
pub(super) enum EntryCheck {
    /// Entry passed all integrity and signature checks.
    Valid { hash: EntryHash, lamport: u64 },
    /// A non-publisher member stream carried an invalid entry; stop reading that stream cleanly
    /// at its last valid predecessor without aborting the sweep.
    InvalidMember(String),
}

pub(super) fn check_stream_coverage(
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

pub(super) fn check_position(
    stream: &RelayStream,
    at: Position,
    source: &str,
) -> Result<Position, String> {
    if at.seq > stream.head_seq {
        return Err(format!(
            "the relay holds stream {} through entry {} only, below entry {} from {source}",
            stream.device_id, stream.head_seq, at.seq
        ));
    }
    if at.seq > 0
        && at.seq == stream.head_seq
        && at
            .hash
            .is_some_and(|hash| hash.to_hex() != stream.head_hash)
    {
        return Err(format!(
            "stream {} at entry {} does not match {source}",
            stream.device_id, at.seq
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
    frozen: Option<(u64, &str)>,
) -> Result<EntryCheck, String> {
    let next = prev.seq + 1;
    let is_member = stream.writer != ctx.publisher_hex;
    let header = entry.header();
    if header.node_key.to_hex() != stream.writer
        || header.device_id.to_hex() != stream.device_id
        || header.writer_seq != next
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
                stream.device_id
            ),
        );
    }
    if (next == 1) != (header.prev_hash == EntryHash::ZERO)
        || prev.hash.is_some_and(|hash| header.prev_hash != hash)
    {
        return reject_entry(
            is_member,
            format!(
                "entry {next} of stream {} does not chain to its predecessor",
                stream.device_id
            ),
        );
    }
    if header.lamport == 0
        || header.lamport >= LAMPORT_LIMIT
        || prev.lamport.is_some_and(|last| header.lamport <= last)
    {
        return reject_entry(
            is_member,
            format!(
                "entry {next} of stream {} carries a non-monotonic or out-of-range lamport",
                stream.device_id
            ),
        );
    }
    if let Err(error) = verify_entry_signature(entry) {
        return reject_entry(
            is_member,
            format!("entry {next} of stream {}: {error}", stream.device_id),
        );
    }
    let hash = match entry_hash(entry) {
        Ok(hash) => hash,
        Err(error) => {
            return reject_entry(
                is_member,
                format!("entry {next} of stream {}: {error}", stream.device_id),
            );
        }
    };
    if stream.is(&ctx.publisher_hex, &ctx.snapshot_device_hex)
        && next == snapshot_head.writer_seq
        && hash != snapshot_head.entry_hash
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
    Ok(EntryCheck::Valid {
        hash,
        lamport: header.lamport,
    })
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
