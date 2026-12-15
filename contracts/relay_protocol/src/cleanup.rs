//! What a relay may delete: the rules of `log.trim` and `blob.drop`
//! (`docs/designs/relay-protocol.md`). No I/O.
//!
//! The reference relay and the LastDB Cloud relay (through its `fold/` submodule) both ask these
//! functions, so the two relays cannot answer a cleanup call by different rules. A relay reads its
//! own store (files, or rows) and passes what it read; what to delete, what to keep and what to
//! refuse is decided here. How a relay stores a floor, batches its deletes and releases bytes is
//! its own.

use std::collections::BTreeSet;

use mutation_log::{label, SignedEntry};

use crate::{
    BlobDropRequest, ErrorAnswer, ErrorCode, StoredItem, StreamPosition, MAX_DROP_DIGESTS,
    MAX_DROP_HEADS, MINIMUM_PROTOCOL_VERSION,
};

/// A refusal by a protocol rule: the code and the field of the error answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// The error code.
    pub code: ErrorCode,
    /// The field the answer names.
    pub field: &'static str,
}

impl Refusal {
    pub(crate) const fn invalid(field: &'static str) -> Self {
        Self {
            code: ErrorCode::InvalidRequest,
            field,
        }
    }

    pub(crate) const fn batch_too_large(field: &'static str) -> Self {
        Self {
            code: ErrorCode::BatchTooLarge,
            field,
        }
    }

    pub(crate) const fn unauthorized(field: &'static str) -> Self {
        Self {
            code: ErrorCode::Unauthorized,
            field,
        }
    }

    pub(crate) const fn forbidden(field: &'static str) -> Self {
        Self {
            code: ErrorCode::Forbidden,
            field,
        }
    }

    pub(crate) const fn upgrade_required(field: &'static str) -> Self {
        Self {
            code: ErrorCode::UpgradeRequired,
            field,
        }
    }
}

impl From<Refusal> for ErrorAnswer {
    fn from(refusal: Refusal) -> Self {
        let mut answer = Self::new(refusal.code, refusal.field);
        if refusal.code == ErrorCode::UpgradeRequired {
            answer.minimum_version = Some(MINIMUM_PROTOCOL_VERSION);
        }
        answer
    }
}

/// True for 64 lowercase hex characters: the form of every id and digest on the wire.
#[must_use]
pub fn is_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// One stored item of a device stream, as the trim rules see it.
#[derive(Clone, Copy, Debug)]
pub enum TrimItem<'a> {
    /// A log segment: a run of sealed entries of a device stream, held in one blob.
    Segment,
    /// An inline signed entry.
    Entry(&'a SignedEntry),
}

impl<'a> TrimItem<'a> {
    /// The item of a stored row.
    #[must_use]
    pub fn of(stored: &'a StoredItem) -> Self {
        match stored {
            StoredItem::Segment(_) => Self::Segment,
            StoredItem::Entry(entry) => Self::Entry(entry),
        }
    }

    /// Whether the item is the creation of a database.
    #[must_use]
    pub const fn is_birth(self) -> bool {
        matches!(self, Self::Entry(SignedEntry::Birth { .. }))
    }
}

/// May a trim drop this stored item?
///
/// On a device stream that a snapshot covers (`snapshot_stream` false): a data entry or a
/// proposal (both are sealed), a segment, the owner's grant and heads entries, which the
/// snapshot carries as signed-log rows, and an entry of a kind this build does not know. On the
/// snapshot stream: only snapshot entries, whether the relay reads them or not (below). Never
/// the creation. A relay refuses the call for an item this function does not permit (403
/// `forbidden`, field `namespace`).
///
/// An entry of a kind the relay does not know goes by the same rule as the entries it knows:
/// only the owner trims, only with a snapshot entry the relay accepts, and only up to the
/// position of the stream that the snapshot names. So it is dropped only by a trim whose
/// position is at or after it. The relay cannot check more of it, and does not try.
///
/// On the snapshot stream that rule covers a snapshot entry the relay cannot read: a frame
/// labelled `log.snapshot` whose `needs` is above the relay's build. The label is in the clear
/// header, and a trim of the snapshot stream drops only the entries before the snapshot entry it
/// names, which the relay accepts. So such an entry goes only when a later snapshot the relay
/// reads supersedes it. A frame of any other label on the snapshot stream still stays.
#[must_use]
pub fn trim_permits(snapshot_stream: bool, item: TrimItem<'_>) -> bool {
    let TrimItem::Entry(entry) = item else {
        // A segment holds sealed entries of a device stream.
        return !snapshot_stream;
    };
    if snapshot_stream {
        return match entry {
            SignedEntry::Snapshot { .. } => true,
            SignedEntry::NotUnderstood { label: name, .. } => name.as_str() == label::LOG_SNAPSHOT,
            _ => false,
        };
    }
    matches!(
        entry,
        SignedEntry::Data { .. }
            | SignedEntry::Grant { .. }
            | SignedEntry::Heads { .. }
            | SignedEntry::NotUnderstood { .. }
    )
}

/// The refusal for a stored item that [`trim_permits`] does not permit.
#[must_use]
pub const fn trim_refused() -> Refusal {
    Refusal::forbidden("namespace")
}

/// The first item a relay stores at or above a position: an entry at its own sequence number, or
/// a segment at the sequence number of its last entry.
#[derive(Clone, Copy, Debug)]
pub struct Holder<'a> {
    /// The first sequence number the item covers: its own for an entry.
    pub first_seq: u64,
    /// The last sequence number the item covers: its own for an entry.
    pub last_seq: u64,
    /// The entry hash of the last entry the item covers: computed for an entry, the publisher's
    /// statement for a segment. `None` when the relay cannot say it.
    pub last_hash: Option<&'a str>,
}

/// Where the trim of one stream to a position ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrimStop {
    /// An item ends at the position and is the entry the snapshot names. The trim goes to the
    /// position.
    At,
    /// The position falls inside a segment. A segment goes whole, so this one stays, and the trim
    /// ends at the sequence number given: the one before the segment's first.
    Before(u64),
}

/// Where the trim of a stream to `through` ends. `holder` is the first item stored at or above
/// `through`, and `expect` the entry hash the snapshot names for `through` (none on the snapshot
/// stream, whose positions the caller takes from the named entry itself).
///
/// - The holder ends at `through`: it must be the entry the snapshot names, so its hash must be
///   `expect`.
/// - The holder is a segment that holds `through` and ends above it: the segment stays and
///   nothing is checked against it.
/// - Nothing holds `through`: the snapshot names a position the relay does not hold.
///
/// A refusal is 400 `invalid_request`, field `through`, and nothing of the stream goes.
pub fn trim_stop(
    through: u64,
    expect: Option<&str>,
    holder: Option<Holder<'_>>,
) -> Result<TrimStop, Refusal> {
    let refused = Refusal::invalid("through");
    let Some(holder) = holder else {
        return Err(refused);
    };
    if holder.last_seq == through {
        if expect.is_some_and(|want| holder.last_hash != Some(want)) {
            return Err(refused);
        }
        return Ok(TrimStop::At);
    }
    if holder.first_seq <= through && through < holder.last_seq {
        return Ok(TrimStop::Before(holder.first_seq.saturating_sub(1)));
    }
    Err(refused)
}

/// The creation never goes. `first` is the item stored at sequence number 1 of a stream that no trim
/// has dropped anything from (`None` when there is none, or the stream has a floor), and `stop`
/// the sequence number the trim of the stream would end at.
///
/// `Ok(true)`: the stream starts with the birth and the trim would drop nothing else, so the
/// stream is left exactly as it is: no floor, and a read from 1 still returns the birth.
/// `Ok(false)`: the stream does not start with the birth. A trim that would drop the birth
/// together with later entries is refused (403 `forbidden`, field `namespace`), because a floor
/// would hide the birth.
pub fn trim_keeps_birth(first: Option<TrimItem<'_>>, stop: u64) -> Result<bool, Refusal> {
    if !first.is_some_and(TrimItem::is_birth) {
        return Ok(false);
    }
    if stop > 1 {
        return Err(trim_refused());
    }
    Ok(true)
}

impl BlobDropRequest {
    /// The form of a `blob.drop` of the publisher `publisher` (its node key, 64 hex), before a
    /// relay reads anything. A refusal is 400 `invalid_request` with the field named here:
    ///
    /// - `database_id`: not 64 hex;
    /// - `snapshot`: a stream of another writer or with the publisher named (the snapshot stream
    ///   is the publisher's, and the publisher is implicit), a `device_id` that is not 64 hex, or
    ///   no entry (`writer_seq` 0);
    /// - `heads`: more than [`MAX_DROP_HEADS`], a head with no entry, an id that is not 64 hex,
    ///   the publisher named as `writer_key`, the snapshot stream, or a stream named twice;
    /// - `sha256`: none, more than [`MAX_DROP_DIGESTS`], not 64 hex, or a digest named twice.
    pub fn check(&self, publisher: &str) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid("database_id"));
        }
        if !is_hex64(&self.snapshot.device_id)
            || self.snapshot.writer_key.is_some()
            || self.snapshot.writer_seq == 0
        {
            return Err(Refusal::invalid("snapshot"));
        }
        let mut streams = BTreeSet::new();
        let heads_fit = self.heads.len() <= MAX_DROP_HEADS
            && self.heads.iter().all(|head| {
                is_hex64(&head.device_id)
                    && head.writer_seq > 0
                    && head
                        .writer_key
                        .as_deref()
                        .is_none_or(|key| is_hex64(key) && key != publisher)
                    && (head.writer_key.is_some() || head.device_id != self.snapshot.device_id)
                    && streams.insert((head.writer_or(publisher), head.device_id.as_str()))
            });
        if !heads_fit {
            return Err(Refusal::invalid("heads"));
        }
        let mut digests = BTreeSet::new();
        let digests_fit = !self.sha256.is_empty()
            && self.sha256.len() <= MAX_DROP_DIGESTS
            && self
                .sha256
                .iter()
                .all(|digest| is_hex64(digest) && digests.insert(digest.as_str()));
        if !digests_fit {
            return Err(Refusal::invalid("sha256"));
        }
        Ok(())
    }

    /// The streams a `blob.drop` is conditional on, each with the field of its 409 `heads`: the
    /// snapshot stream first (`snapshot`), then each listed stream of the publisher (`heads`).
    ///
    /// Only the publisher's own streams are a condition. A head on another writer's stream (a
    /// member of a shared database) is checked for form by [`Self::check`] and is no condition:
    /// the relay does not ask whether a member still needs a file, and a file goes with the
    /// snapshot or log entry that owns it.
    #[must_use]
    pub fn fenced(&self, publisher: &str) -> Vec<(&StreamPosition, &'static str)> {
        self.fenced_for(publisher, false)
    }

    /// Include member streams in the fence when write-grant members can publish
    /// record files (`fence_members`).
    #[must_use]
    pub fn fenced_for(
        &self,
        publisher: &str,
        fence_members: bool,
    ) -> Vec<(&StreamPosition, &'static str)> {
        let mut streams = Vec::with_capacity(self.heads.len() + 1);
        streams.push((&self.snapshot, "snapshot"));
        for head in &self.heads {
            if fence_members || head.writer_or(publisher) == publisher {
                streams.push((head, "heads"));
            }
        }
        streams
    }
}
