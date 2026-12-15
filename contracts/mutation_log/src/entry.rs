//! The typed entry: one verified frame, read into the fields the node works with.
//!
//! A [`SignedEntry`] exists only as a frame that verified ([`SignedEntry::from_frame`]) or that
//! this process signed (the author functions). It keeps the exact bytes of its frame, and those
//! bytes are what is stored and sent ([`SignedEntry::frame`]): nothing rebuilds them from the
//! typed fields. Its id is `SHA-256(frame)` ([`SignedEntry::id`]).
//!
//! In JSON (a relay request or answer) an entry is one string: its frame in base64url without
//! padding. Reading that string verifies the frame.
//!
//! How the typed fields map to the frame:
//!
//! | Typed | Frame |
//! |---|---|
//! | [`EntryHeader::node_key`] | the signer |
//! | [`EntryHeader::device_id`] | `stream` |
//! | [`EntryHeader::writer_seq`], [`EntryHeader::prev_hash`] | `seq`, `prev` |
//! | [`EntryHeader::time`] | `time`, the one clock of an entry |
//! | [`EntryHeader::needs`], [`EntryHeader::written_by`] | `needs`, `written_by` |
//! | [`EntryHeader::seen_heads`] | `seen` |
//! | [`SignedEntry::Birth`] | `log.create`; the owner is the signer |
//! | [`SignedEntry::Data`] with [`StreamKind::Direct`] | `log.data`; the payload is the sealed bytes |
//! | [`SignedEntry::Data`] with [`StreamKind::Proposal`] | `log.proposal`; the payload is `one_time_public(32) ‖ sealed` |
//! | [`DataBody::incorporated_from`] | the entry id of the accepted proposal |
//!
//! A frame of a label this build does not know, or of any label with a `needs` newer than this
//! build, verifies and reads as
//! [`SignedEntry::NotUnderstood`]: its header is typed, its body is only the bytes of the frame.
//! A holder checks its signature and its chain link, keeps and passes on its exact bytes, and
//! applies nothing of it ([`SignedEntry::understood`]).

use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::frame::{read_frame, Frame};
use crate::frame_body::FrameBody;
use crate::ids::{DatabaseId, DeviceId, EntryHash, Hex32, NodeKey};
use crate::kinds::{EntryKind, Grantee, Role, StreamKind};
use crate::unified::FrameError;
use crate::versions::{reads, Version};

pub use crate::snapshot_body::{SnapshotBody, SnapshotThrough};

/// Why bytes were not read as a signed entry.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EntryReadError {
    /// The bytes are not a frame that verifies.
    #[error("not a signed entry: {0}")]
    Invalid(#[from] FrameError),
}

/// The header fields of a signed entry, with the frame they were read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryHeader {
    /// The database the entry belongs to.
    pub database_id: DatabaseId,
    /// The Ed25519 public key that signed the entry.
    pub node_key: NodeKey,
    /// The stream of the signer that the entry is on.
    pub device_id: DeviceId,
    /// Gapless sequence within the stream (≥ 1).
    pub writer_seq: u64,
    /// The id of the previous entry in this stream (zeros when `writer_seq == 1`).
    pub prev_hash: EntryHash,
    /// The one clock of an entry: the order value, a time in milliseconds. It is above the
    /// previous entry of the stream and every cited entry, and below [`crate::LAMPORT_LIMIT`].
    pub time: u64,
    /// The oldest LastDB that understands the entry. An entry that needs a newer LastDB than
    /// this build reads as [`SignedEntry::NotUnderstood`], whatever its label.
    pub needs: Version,
    /// The LastDB version of the build that signed the entry. It is shown in readouts and is
    /// never a basis for access.
    pub written_by: Version,
    /// The ids of the entries this entry cites, ascending.
    pub seen_heads: Vec<EntryHash>,
    id: EntryHash,
    frame: Arc<[u8]>,
}

impl EntryHeader {
    /// The id of the entry: `SHA-256(frame)`.
    #[must_use]
    pub const fn id(&self) -> EntryHash {
        self.id
    }

    /// The exact bytes of the frame, as signed and as received.
    #[must_use]
    pub fn frame(&self) -> &[u8] {
        &self.frame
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
    /// Tip entry id.
    pub entry_hash: EntryHash,
}

/// The body of a creation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BirthBody {
    /// The owner of the database: the signer of the creation.
    pub owner: NodeKey,
    /// The salt in the database id.
    pub db_salt: Hex32,
}

/// The body of a data entry. The content is always sealed; this crate never opens it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataBody {
    /// Direct (`log.data`) or proposal (`log.proposal`).
    pub stream: StreamKind,
    /// A direct entry: the sealed bytes. A proposal: `one_time_public(32) ‖ sealed`.
    pub payload: Vec<u8>,
    /// The id of the file blob the entry names, if any. A proposal names none.
    pub file: Option<Hex32>,
    /// The entry id of the proposal this owner write accepts, if any.
    pub incorporated_from: Option<EntryHash>,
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
    /// one. A relay stops serving the grantee at this time by its own clock.
    /// Renewal is a later grant.
    pub until_ms: u64,
    /// Renew-until: the owner's intent, in milliseconds since the epoch. An owner
    /// device renews the grant while this is ahead; removing a member sets it to
    /// now. Nothing enforces it; only `until_ms` counts. Absent: the grant carries
    /// no renewal intent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_until_ms: Option<u64>,
}

/// Heads attestation body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadsBody {
    /// Publisher tip vector.
    pub publisher_heads: Vec<DeviceHead>,
}

/// A signed entry: a frame that verified, of a label this build knows or of one it does not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SignedEntry {
    /// The creation of the database (`log.create`).
    Birth {
        /// The header.
        header: EntryHeader,
        /// The body.
        body: BirthBody,
    },
    /// A data change (`log.data`) or a proposed one (`log.proposal`).
    Data {
        /// The header.
        header: EntryHeader,
        /// The body.
        body: DataBody,
    },
    /// A grant (`log.grant`).
    Grant {
        /// The header.
        header: EntryHeader,
        /// The body.
        body: GrantBody,
    },
    /// The owner's stream heads (`log.heads`).
    Heads {
        /// The header.
        header: EntryHeader,
        /// The body.
        body: HeadsBody,
    },
    /// The name of a snapshot (`log.snapshot`).
    Snapshot {
        /// The header.
        header: EntryHeader,
        /// The body.
        body: SnapshotBody,
    },
    /// A frame of a label this build does not know, or one that needs a newer LastDB than this
    /// build. Its signature verified and its header is read; its body is not. The bytes of the
    /// frame are kept as received.
    NotUnderstood {
        /// The header.
        header: EntryHeader,
        /// The label of the frame.
        label: String,
    },
}

/// True when `label`, which is not one of the six log labels, is one this build still applies.
/// Only a proof build has one: [`crate::label::LOG_PROOF_FUTURE`].
#[cfg(feature = "proof-future-label")]
fn applied_extra_label(label: &str) -> bool {
    label == crate::labels::label::LOG_PROOF_FUTURE
}

/// True when `label`, which is not one of the six log labels, is one this build still applies.
/// A build without the proof feature has none.
#[cfg(not(feature = "proof-future-label"))]
const fn applied_extra_label(_label: &str) -> bool {
    false
}

impl SignedEntry {
    /// Verify a frame over its bytes as received and read it as a typed entry.
    ///
    /// # Errors
    ///
    /// [`EntryReadError::Invalid`] for bytes that are not a frame that verifies. A frame that
    /// verifies and carries a label this build does not know is not an error: it reads as
    /// [`Self::NotUnderstood`].
    pub fn from_frame(bytes: &[u8]) -> Result<Self, EntryReadError> {
        let frame = read_frame(bytes)?;
        Ok(Self::of_frame(frame, Arc::from(bytes)))
    }

    /// The typed entry of a frame that verified or that this process just signed.
    pub(crate) fn of_frame(frame: Frame, bytes: Arc<[u8]>) -> Self {
        let header = EntryHeader {
            database_id: frame.header.database,
            node_key: frame.header.signer,
            device_id: frame.header.stream,
            writer_seq: frame.header.seq,
            prev_hash: frame.header.prev,
            time: frame.header.time,
            needs: frame.header.needs,
            written_by: frame.header.written_by,
            seen_heads: frame.header.seen,
            id: frame.id,
            frame: bytes,
        };
        match frame.body {
            FrameBody::Create { salt } => Self::Birth {
                body: BirthBody {
                    owner: header.node_key,
                    db_salt: salt,
                },
                header,
            },
            FrameBody::Grant(body) => Self::Grant { header, body },
            FrameBody::Data {
                file,
                proposal,
                sealed,
            } => Self::Data {
                header,
                body: DataBody {
                    stream: StreamKind::Direct,
                    payload: sealed,
                    file,
                    incorporated_from: proposal,
                },
            },
            FrameBody::Proposal {
                one_time_public,
                sealed,
            } => {
                let mut payload = Vec::with_capacity(32 + sealed.len());
                payload.extend_from_slice(one_time_public.as_bytes());
                payload.extend_from_slice(&sealed);
                Self::Data {
                    header,
                    body: DataBody {
                        stream: StreamKind::Proposal,
                        payload,
                        file: None,
                        incorporated_from: None,
                    },
                }
            }
            FrameBody::Heads(publisher_heads) => Self::Heads {
                header,
                body: HeadsBody { publisher_heads },
            },
            FrameBody::Snapshot(body) => Self::Snapshot { header, body },
            FrameBody::NotUnderstood { label, .. } => Self::NotUnderstood { header, label },
        }
    }

    /// True when this build applies the entry: it is of one of the six log labels and needs
    /// no newer LastDB than this build. `false` for a frame of a label this build does not
    /// know and for one that needs a newer LastDB. A holder keeps such a frame and applies
    /// nothing at or after it on its stream until a build that understands it reads it.
    #[must_use]
    pub fn understood(&self) -> bool {
        match self {
            Self::NotUnderstood { header, label } => {
                reads(header.needs) && applied_extra_label(label)
            }
            _ => true,
        }
    }

    /// The label of a frame this build does not apply. `None` for an entry it applies.
    #[must_use]
    pub fn not_understood_label(&self) -> Option<&str> {
        match self {
            Self::NotUnderstood { label, .. } if !self.understood() => Some(label),
            _ => None,
        }
    }

    /// The LastDB version the entry needs, when that is newer than this build: the version to
    /// name when the holder says "upgrade LastDB". `None` for an entry this build is new
    /// enough for.
    #[must_use]
    pub fn needs_newer(&self) -> Option<Version> {
        let needs = self.header().needs;
        (!reads(needs)).then_some(needs)
    }

    /// Read an entry from its JSON string form: the frame in base64url without padding.
    ///
    /// # Errors
    ///
    /// As [`Self::from_frame`]; text that is not base64url reads as a short frame.
    pub fn from_text(text: &str) -> Result<Self, EntryReadError> {
        let bytes = URL_SAFE_NO_PAD
            .decode(text.as_bytes())
            .map_err(|_| EntryReadError::Invalid(FrameError::Short))?;
        Self::from_frame(&bytes)
    }

    /// The JSON string form of the entry: its frame in base64url without padding.
    #[must_use]
    pub fn to_text(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.frame())
    }

    /// The exact bytes of the frame: what is stored and what is sent.
    #[must_use]
    pub fn frame(&self) -> &[u8] {
        self.header().frame()
    }

    /// The id of the entry: `SHA-256(frame)`.
    #[must_use]
    pub const fn id(&self) -> EntryHash {
        self.header().id
    }

    /// Borrow the header.
    #[must_use]
    pub const fn header(&self) -> &EntryHeader {
        match self {
            Self::Birth { header, .. }
            | Self::Data { header, .. }
            | Self::Grant { header, .. }
            | Self::Heads { header, .. }
            | Self::Snapshot { header, .. }
            | Self::NotUnderstood { header, .. } => header,
        }
    }

    /// Kind discriminant.
    #[must_use]
    pub const fn kind(&self) -> EntryKind {
        match self {
            Self::Birth { .. } => EntryKind::Birth,
            Self::Data { .. } => EntryKind::Data,
            Self::Grant { .. } => EntryKind::Grant,
            Self::Heads { .. } => EntryKind::Heads,
            Self::Snapshot { .. } => EntryKind::Snapshot,
            Self::NotUnderstood { .. } => EntryKind::NotUnderstood,
        }
    }
}

/// In JSON an entry is its frame, in base64url without padding.
impl Serialize for SignedEntry {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_text())
    }
}

/// Reading an entry from JSON verifies its frame.
impl<'de> Deserialize<'de> for SignedEntry {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::from_text(&text).map_err(serde::de::Error::custom)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for SignedEntry {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SignedEntry".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::SignedEntry").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[A-Za-z0-9_-]+$",
            "description": "One signed change: the exact bytes of its frame (signer(32) ‖ signature(64) ‖ label ‖ 0x00 ‖ header ‖ body), in base64url without padding."
        })
    }
}
