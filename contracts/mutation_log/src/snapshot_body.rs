//! The signed snapshot manifest and stream positions.

use crate::ids::{EntryId, Hex32, NodeKey, StreamId};
use serde::{Deserialize, Serialize};

/// One stream position a snapshot covers. The names are those of the frame header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SnapshotThrough {
    /// Signer of this stream. Omitted for a stream signed by the snapshot owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) signer: Option<NodeKey>,
    /// The stream.
    pub(crate) stream: StreamId,
    /// Last `seq` of that stream that the snapshot holds.
    pub seq: u64,
    /// The entry id of that entry.
    pub entry_id: EntryId,
    /// The order value (`time`) of that entry, in milliseconds since the Unix epoch.
    pub time: u64,
}

impl SnapshotThrough {
    /// Record a position with the owner implicit in its wire form.
    pub fn new(
        owner: NodeKey,
        stream: crate::SignerStream,
        seq: u64,
        entry_id: EntryId,
        time: u64,
    ) -> Self {
        Self {
            signer: (stream.signer != owner).then_some(stream.signer),
            stream: stream.stream,
            seq,
            entry_id,
            time,
        }
    }

    /// Construct a stream position from its explicit parts (used when decoding persisted snapshots).
    #[must_use]
    pub fn from_parts(
        signer: Option<NodeKey>,
        stream: StreamId,
        seq: u64,
        entry_id: EntryId,
        time: u64,
    ) -> Self {
        Self {
            signer,
            stream,
            seq,
            entry_id,
            time,
        }
    }

    /// Explicit signer when the stream was not signed by the snapshot owner.
    #[must_use]
    pub fn signer(&self) -> Option<NodeKey> {
        self.signer
    }

    /// The covered stream.
    #[must_use]
    pub fn stream(&self) -> StreamId {
        self.stream
    }

    /// The stream of a owner-only position. Single-signer consumers must decline other positions.
    pub fn owner_stream(&self) -> Option<StreamId> {
        self.signer.is_none().then_some(self.stream)
    }

    /// Resolve a covered stream using the signer of the enclosing snapshot.
    pub fn stream_id(&self, owner: NodeKey) -> crate::SignerStream {
        crate::SignerStream {
            signer: self.signer.unwrap_or(owner),
            stream: self.stream,
        }
    }

    /// Whether this position extends the same chain position in a previous snapshot.
    pub fn covers(&self, previous: &Self, owner: NodeKey) -> bool {
        self.stream_id(owner) == previous.stream_id(owner)
            && (self.seq > previous.seq
                || (self.seq == previous.seq
                    && self.entry_id == previous.entry_id
                    && self.time == previous.time))
    }
}

/// Snapshot body. The manifest and every file it lists are blobs on the relay.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SnapshotBody {
    /// SHA-256 of the manifest blob.
    pub manifest_blob_id: Hex32,
    /// Length of the manifest blob in bytes.
    pub manifest_bytes: u64,
    /// The stream positions the snapshot covers, ascending by signer and device id. A
    /// reader of the snapshot reads each stream after its position.
    pub through: Vec<SnapshotThrough>,
}
