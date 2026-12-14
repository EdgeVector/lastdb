//! Signed entry shapes matching OpenAPI `SignedEntry` schemas.

use serde::{Deserialize, Serialize};
use sha2::Digest as _;

use crate::ids::{DatabaseId, DeviceId, EntryHash, Hex32, NodeKey};
use crate::kinds::{EntryKind, Grantee, Role, StreamKind};

pub use crate::snapshot_body::{SnapshotBody, SnapshotThrough};

/// Common header fields shared by every signed entry (OpenAPI).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct EntryHeader {
    /// Self-certifying database id.
    pub database_id: DatabaseId,
    /// Writer Ed25519 public key.
    pub node_key: NodeKey,
    /// Device stream id.
    pub device_id: DeviceId,
    /// Gapless sequence within the stream (≥ 1).
    pub writer_seq: u64,
    /// Previous entry hash in this stream (zeros when `writer_seq == 1`).
    pub prev_hash: EntryHash,
    /// Wall clock of the write, in milliseconds. Display only.
    pub authored_at_ms: u64,
    /// The order value: a time in milliseconds, above the previous entry of the
    /// stream and every cited entry, and below [`crate::LAMPORT_LIMIT`].
    pub lamport: u64,
    /// Entry hashes this entry depends on (sorted ascending on the wire).
    pub seen_heads: Vec<EntryHash>,
    /// Ed25519 signature over `signed_bytes`, base64url no-pad (86 chars).
    pub signature: String,
}

impl EntryHeader {
    /// The one time a frame of the unified protocol carries: the order value, in
    /// milliseconds. `authored_at_ms` is not carried by a frame; an entry filled from a frame
    /// holds this value in both fields.
    #[must_use]
    pub const fn time(&self) -> u64 {
        self.lamport
    }
}

/// File attachment on a data entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MutationFileRef {
    /// Opaque file handle (1..=256 UTF-8 bytes).
    pub file_handle: String,
    /// SHA-256 of committed file bytes.
    pub sha256: Hex32,
}

/// Publisher incorporation of a proposal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct IncorporatedFrom {
    /// Proposal writer node key.
    pub node_key: NodeKey,
    /// Proposal device id.
    pub device_id: DeviceId,
    /// Proposal writer_seq.
    pub writer_seq: u64,
    /// SHA-256 of the proposal signature raw bytes.
    pub signature_sha256: Hex32,
}

impl IncorporatedFrom {
    /// The identity of a data proposal, as an incorporation names it. `None`
    /// when `entry` is not a data proposal or its signature does not decode.
    #[must_use]
    pub fn of_proposal(entry: &SignedEntry) -> Option<Self> {
        let SignedEntry::Data { header, body } = entry else {
            return None;
        };
        if body.stream != StreamKind::Proposal {
            return None;
        }
        let sig = crate::wire::decode_signature_b64url(&header.signature).ok()?;
        let digest: [u8; 32] = sha2::Sha256::digest(sig).into();
        Some(Self {
            node_key: header.node_key,
            device_id: header.device_id,
            writer_seq: header.writer_seq,
            signature_sha256: Hex32::from_bytes(digest),
        })
    }
}

/// Per-device tip cited in a `heads` entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DeviceHead {
    /// Device id of the tip stream (same publisher node).
    pub device_id: DeviceId,
    /// Tip writer_seq.
    pub writer_seq: u64,
    /// Tip entry hash.
    pub entry_hash: EntryHash,
}

/// Birth body fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BirthBody {
    /// Owner node key (from birth).
    pub owner: NodeKey,
    /// Database salt (hex).
    pub db_salt: Hex32,
    /// Db-key signature over the owner and salt (base64url 86).
    pub birth_signature: String,
}

/// Data body fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DataBody {
    /// Direct vs proposal.
    pub stream: StreamKind,
    /// Application namespace (1..=128).
    pub namespace: String,
    /// Payload bytes (wire `payload_b64`); see [`crate::payload`].
    #[serde(rename = "payload_b64", with = "payload_b64_serde")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub payload: Vec<u8>,
    /// Optional file ref.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<MutationFileRef>,
    /// Optional incorporation of a proposal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incorporated_from: Option<IncorporatedFrom>,
    /// Grant device binding. Rejected on a proposal and unused on direct entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_at_device: Option<DeviceId>,
    /// Grant seq binding. Rejected on a proposal and unused on direct entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_at_seq: Option<u64>,
}

mod payload_b64_serde {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&URL_SAFE_NO_PAD.encode(v))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        URL_SAFE_NO_PAD
            .decode(s.as_bytes())
            .map_err(serde::de::Error::custom)
    }
}

/// Grant body fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GrantBody {
    /// Grantee (`any` or member key).
    pub grantee: Grantee,
    /// Role granted. Grants only add: the grantee holds the strongest role in force.
    pub role: Role,
    /// The grant end: milliseconds since the epoch (exclusive). Every grant has
    /// one; a grant without it does not decode. A relay stops serving the
    /// grantee at this time by its own clock. Renewal is a later grant.
    pub until_ms: u64,
    /// Renew-until: the owner's intent, in milliseconds since the epoch. An owner
    /// device renews the grant while this is ahead; removing a member sets it to
    /// now. Nothing enforces it; only `until_ms` counts. Absent: the grant carries
    /// no renewal intent, and its signed bytes are those of a grant without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_until_ms: Option<u64>,
}

/// Heads attestation body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct HeadsBody {
    /// Publisher tip vector.
    pub publisher_heads: Vec<DeviceHead>,
}

/// Full signed entry (OpenAPI `SignedEntry` oneOf).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SignedEntry {
    /// Birth.
    Birth {
        /// Common signed header.
        #[serde(flatten)]
        header: EntryHeader,
        /// Const namespace `"birth"`.
        namespace: String,
        /// Birth body fields.
        #[serde(flatten)]
        body: BirthBody,
    },
    /// Data mutation.
    Data {
        /// Common signed header.
        #[serde(flatten)]
        header: EntryHeader,
        /// Data body fields.
        #[serde(flatten)]
        body: DataBody,
    },
    /// Grant.
    Grant {
        /// Common signed header.
        #[serde(flatten)]
        header: EntryHeader,
        /// Const namespace `"grant"`.
        namespace: String,
        /// Grant body fields.
        #[serde(flatten)]
        body: GrantBody,
    },
    /// Heads.
    Heads {
        /// Common signed header.
        #[serde(flatten)]
        header: EntryHeader,
        /// Const namespace `"heads"`.
        namespace: String,
        /// Heads body fields.
        #[serde(flatten)]
        body: HeadsBody,
    },
    /// Snapshot.
    Snapshot {
        /// Common signed header.
        #[serde(flatten)]
        header: EntryHeader,
        /// Const namespace `"snapshot"`.
        namespace: String,
        /// Snapshot body fields.
        #[serde(flatten)]
        body: SnapshotBody,
    },
}

impl SignedEntry {
    /// Borrow the common header.
    #[must_use]
    pub fn header(&self) -> &EntryHeader {
        match self {
            Self::Birth { header, .. }
            | Self::Data { header, .. }
            | Self::Grant { header, .. }
            | Self::Heads { header, .. }
            | Self::Snapshot { header, .. } => header,
        }
    }

    /// Mutable header (for signing helpers that fill `signature`).
    pub fn header_mut(&mut self) -> &mut EntryHeader {
        match self {
            Self::Birth { header, .. }
            | Self::Data { header, .. }
            | Self::Grant { header, .. }
            | Self::Heads { header, .. }
            | Self::Snapshot { header, .. } => header,
        }
    }

    /// Kind discriminant.
    #[must_use]
    pub fn kind(&self) -> EntryKind {
        match self {
            Self::Birth { .. } => EntryKind::Birth,
            Self::Data { .. } => EntryKind::Data,
            Self::Grant { .. } => EntryKind::Grant,
            Self::Heads { .. } => EntryKind::Heads,
            Self::Snapshot { .. } => EntryKind::Snapshot,
        }
    }
}
