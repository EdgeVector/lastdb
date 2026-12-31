//! A private copy of a database's current stream heads and latest signed snapshot.
//! The relay publishes the entire object together. A missing or unusable object
//! sends the reader back to the normal signed listing, never to an empty database.
//!
//! Current LastDB clients do not opt into this surface (relay-removal phase 2c);
//! they use grant-admitted `log/streams` or Direct Sync discovery. Hosted relays
//! still serve the opt-in for older clients until classic call counts reach zero.

use mutation_log::{verify_named_snapshot, DatabaseId, NodeKey, SignedEntry, SNAPSHOT_STREAM};
use serde::{Deserialize, Serialize};

use crate::{database_version, is_hex64, StreamHead};

/// Optional hint on a signed, whole-database `log.streams` request. No authority
/// comes from the hint. The relay must admit the caller before issuing a URL.
pub const REQUEST: (&str, &str) = ("x-lastdb-discovery", "v1");
/// Successful listing responses may supply a private, temporary GET of one object.
pub const URL: &str = "x-lastdb-discovery-url";
/// Maximum duration between authorization checks for a direct reader.
pub const LEASE: std::time::Duration = std::time::Duration::from_secs(300);
/// Bound the direct download. Larger listings still use the relay.
pub const MAX_BYTES: usize = 1024 * 1024;

/// All readers of the same database see the same ordered stream positions.
/// Contains no data access URLs or credentials.
#[derive(Clone, Serialize, Deserialize)]
pub struct Index {
    /// Database to which every stream and the snapshot belong.
    pub database_id: String,
    /// Publisher of this database.
    pub owner: String,
    /// The complete, ordered listing, including the snapshot stream if present.
    pub streams: Vec<StreamHead>,
    /// Exact owner-signed frame with the manifest digest and each covered
    /// stream's last included position. Resume after that position.
    pub snapshot: Option<SignedEntry>,
    version: String,
}

impl Index {
    /// Construct a view from a committed listing and its matching snapshot.
    #[must_use]
    pub fn new(
        database_id: String,
        owner: String,
        streams: Vec<StreamHead>,
        snapshot: Option<SignedEntry>,
    ) -> Self {
        let version = database_version(&streams);
        Self {
            database_id,
            owner,
            streams,
            snapshot,
            version,
        }
    }

    /// The same change indicator as a signed `log.changed` response.
    #[must_use]
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Compare against the last accepted listing for this database. A missing
    /// stream, a rewind or two identities at the same position requires a
    /// fresh authenticated listing. A new stream counts as an advance.
    #[must_use]
    pub fn advanced_from(&self, previous: &[StreamHead]) -> Option<bool> {
        let mut advanced = self.streams.len() > previous.len();
        for old in previous {
            let index = self
                .streams
                .binary_search_by(|head| {
                    (&head.signer, &head.stream).cmp(&(&old.signer, &old.stream))
                })
                .ok()?;
            let head = &self.streams[index];
            if head.head_seq < old.head_seq
                || (head.head_seq == old.head_seq && head.head_entry_id != old.head_entry_id)
            {
                return None;
            }
            advanced |= head.head_seq > old.head_seq;
        }
        Some(advanced)
    }

    /// Refuse a torn listing or a snapshot that moved during publication.
    #[must_use]
    pub fn encode(&self) -> Option<Vec<u8>> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).ok()?;
        (bytes.len() <= MAX_BYTES).then_some(bytes)
    }

    /// Read only a complete view of the requested database. Decoding the
    /// signed frame also verifies its signature over the original bytes.
    #[must_use]
    pub fn decode(bytes: &[u8], database_id: &str) -> Option<Self> {
        if bytes.len() > MAX_BYTES {
            return None;
        }
        let index: Self = serde_json::from_slice(bytes).ok()?;
        if index.database_id != database_id {
            return None;
        }
        index.validate()?;
        Some(index)
    }

    fn validate(&self) -> Option<()> {
        let database = DatabaseId::from_hex(&self.database_id).ok()?;
        let owner = NodeKey::from_hex(&self.owner).ok()?;
        let snapshot_stream = SNAPSHOT_STREAM.to_hex();
        let mut previous = None;
        let mut latest = None;
        for head in &self.streams {
            let signer = head.signer.as_deref()?;
            let key = (signer, head.stream.as_str());
            if !is_hex64(signer)
                || !is_hex64(&head.stream)
                || !is_hex64(&head.head_entry_id)
                || head.head_seq == 0
                || previous.is_some_and(|prior| prior >= key)
            {
                return None;
            }
            previous = Some(key);
            if signer == self.owner && head.stream == snapshot_stream {
                latest = Some(head);
            }
        }
        if self.version != database_version(&self.streams) {
            return None;
        }
        match (latest, &self.snapshot) {
            (None, None) => Some(()),
            (Some(head), Some(frame)) if head.head_entry_id == frame.id().to_hex() => {
                verify_named_snapshot(&database, &owner, &SNAPSHOT_STREAM, head.head_seq, frame)
                    .ok()?;
                Some(())
            }
            _ => None,
        }
    }
}
