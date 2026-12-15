//! The signed snapshot manifest and stream positions.

use crate::ids::{DeviceId, EntryHash, Hex32, NodeKey};
use serde::{Deserialize, Serialize};

/// One stream position a snapshot covers. The names are those of the frame header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SnapshotThrough {
    /// Signer of this stream. Omitted for a stream signed by the snapshot publisher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) signer: Option<NodeKey>,
    /// The stream.
    pub(crate) stream: DeviceId,
    /// Last `seq` of that stream that the snapshot holds.
    pub seq: u64,
    /// The entry id of that entry.
    pub entry_id: EntryHash,
    /// The order value (`time`) of that entry.
    pub time: u64,
}

impl SnapshotThrough {
    /// Record a position with the publisher implicit in its wire form.
    pub fn new(
        publisher: NodeKey,
        stream: crate::StreamId,
        seq: u64,
        entry_id: EntryHash,
        time: u64,
    ) -> Self {
        Self {
            signer: (stream.node_key != publisher).then_some(stream.node_key),
            stream: stream.device_id,
            seq,
            entry_id,
            time,
        }
    }

    /// Construct a stream position from its explicit parts (used when decoding persisted snapshots).
    #[must_use]
    pub fn from_parts(
        signer: Option<NodeKey>,
        stream: DeviceId,
        seq: u64,
        entry_id: EntryHash,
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

    /// Explicit signer when the stream was not signed by the snapshot publisher.
    #[must_use]
    pub fn signer(&self) -> Option<NodeKey> {
        self.signer
    }

    /// The covered stream.
    #[must_use]
    pub fn stream(&self) -> DeviceId {
        self.stream
    }

    /// The stream of a publisher-only position. Single-signer consumers must decline other positions.
    pub fn publisher_stream(&self) -> Option<DeviceId> {
        self.signer.is_none().then_some(self.stream)
    }

    /// Resolve a covered stream using the signer of the enclosing snapshot.
    pub fn stream_id(&self, publisher: NodeKey) -> crate::StreamId {
        crate::StreamId {
            node_key: self.signer.unwrap_or(publisher),
            device_id: self.stream,
        }
    }

    /// Whether this position extends the same chain position in a previous snapshot.
    pub fn covers(&self, previous: &Self, publisher: NodeKey) -> bool {
        self.stream_id(publisher) == previous.stream_id(publisher)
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
    pub manifest_sha256: Hex32,
    /// Length of the manifest blob in bytes.
    pub manifest_bytes: u64,
    /// The stream positions the snapshot covers, ascending by signer and device id. A
    /// reader of the snapshot reads each stream after its position.
    pub through: Vec<SnapshotThrough>,
}
