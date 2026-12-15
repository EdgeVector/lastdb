//! The bodies of the six log labels.
//!
//! | Label | Body |
//! |---|---|
//! | `log.create` | `salt(32)` |
//! | `log.grant` | `grantee(32) ‖ role(1) ‖ until(8) ‖ renew_until(8)` |
//! | `log.data` | `flags(1) ‖ [file blob id(32)] ‖ [proposal entry id(32)] ‖ sealed` |
//! | `log.proposal` | `one_time_public(32) ‖ sealed` |
//! | `log.heads` | `count(2) ‖ count × (stream(32) ‖ seq(8) ‖ entry id(32))` |
//! | `log.snapshot` | `manifest blob id(32) ‖ manifest size(8) ‖ count(2) ‖ count × (signer(32) ‖ stream(32) ‖ seq(8) ‖ entry id(32) ‖ time(8))` |
//!
//! Layout choices, each the simplest that keeps the meaning of the entries before the unified
//! protocol:
//!
//! - **Anyone.** A grantee of 32 zero bytes is the public grantee. Zero bytes are a weak
//!   Ed25519 point, which no entry may be signed with, so no member is lost.
//! - **No renew time.** `renew_until` zero is "none". Nothing reads a renew time that is not
//!   ahead of now, so a renew time of zero and no renew time mean the same.
//! - **Role.** 0 read, 1 submit, 2 write: the bytes of [`Role::wire_byte`].
//! - **Flags of `log.data`.** Bit 0: a file blob id follows. Bit 1: the entry id of the accepted
//!   proposal follows. These are the two bits in use before; the retired third bit and every
//!   other bit must be zero.
//! - **Heads.** 1 to 256 heads, as before.
//! - **Snapshot positions.** At most 1024, ascending by signer and then stream, each with its
//!   signer. The form without the owner's key is gone: there is one layout.
//! - **A sealed body** is the bytes that were sealed. This codec never opens it and does not
//!   read its wrapper byte, so a new wrapper byte needs no new label.

use crate::entry::{DeviceHead, GrantBody};
use crate::frame::Reader;
use crate::ids::{EntryHash, Hex32, NodeKey, StreamId};
use crate::kinds::{Grantee, Role};
use crate::labels::LogLabel;
use crate::snapshot_body::{SnapshotBody, SnapshotThrough};

const FLAG_FILE: u8 = 0x01;
const FLAG_PROPOSAL: u8 = 0x02;
const HEADS_MAX: usize = 256;
const SNAPSHOT_POSITIONS_MAX: usize = 1024;

/// The body of a signed change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameBody {
    /// `log.create`: the creation of the database, signed once by its owner.
    Create {
        /// The salt in the database id.
        salt: Hex32,
    },
    /// `log.grant`: a grant of a role until a time.
    Grant(GrantBody),
    /// `log.data`: a sealed data change.
    Data {
        /// The id of the file blob the change names, if any.
        file: Option<Hex32>,
        /// The entry id of the proposal this owner write accepts, if any.
        proposal: Option<EntryHash>,
        /// The sealed content, as the bytes that were sealed.
        sealed: Vec<u8>,
    },
    /// `log.proposal`: a change a member proposes, sealed to the owner.
    Proposal {
        /// The one-time public key the content is sealed with.
        one_time_public: Hex32,
        /// The sealed content, as the bytes that were sealed.
        sealed: Vec<u8>,
    },
    /// `log.heads`: the owner's stream heads.
    Heads(Vec<DeviceHead>),
    /// `log.snapshot`: the name of a snapshot and the stream positions it covers.
    Snapshot(SnapshotBody),
    /// A label this build does not know, or a body of any label in a frame that needs a newer
    /// LastDB than this build. The bytes are kept as received.
    NotUnderstood {
        /// The label of the frame.
        label: String,
        /// The bytes after the header.
        body: Vec<u8>,
    },
}

impl FrameBody {
    /// The label a frame with this body carries.
    #[must_use]
    pub fn label(&self) -> &str {
        match self {
            Self::Create { .. } => LogLabel::Create.as_str(),
            Self::Grant(_) => LogLabel::Grant.as_str(),
            Self::Data { .. } => LogLabel::Data.as_str(),
            Self::Proposal { .. } => LogLabel::Proposal.as_str(),
            Self::Heads(_) => LogLabel::Heads.as_str(),
            Self::Snapshot(_) => LogLabel::Snapshot.as_str(),
            Self::NotUnderstood { label, .. } => label.as_str(),
        }
    }

    /// True when the body was read: its label is one this build knows and its frame needs no
    /// newer LastDB.
    #[must_use]
    pub fn understood(&self) -> bool {
        !matches!(self, Self::NotUnderstood { .. })
    }

    pub(crate) fn encode(&self, signer: NodeKey, out: &mut Vec<u8>) -> Result<(), &'static str> {
        match self {
            Self::Create { salt } => out.extend_from_slice(salt.as_bytes()),
            Self::Grant(body) => encode_grant(body, out)?,
            Self::Data {
                file,
                proposal,
                sealed,
            } => {
                let file_flag = if file.is_some() { FLAG_FILE } else { 0 };
                let proposal_flag = if proposal.is_some() { FLAG_PROPOSAL } else { 0 };
                out.push(file_flag | proposal_flag);
                for id in file.iter().chain(proposal) {
                    out.extend_from_slice(id.as_bytes());
                }
                out.extend_from_slice(sealed);
            }
            Self::Proposal {
                one_time_public,
                sealed,
            } => {
                out.extend_from_slice(one_time_public.as_bytes());
                out.extend_from_slice(sealed);
            }
            Self::Heads(heads) => encode_heads(heads, out)?,
            Self::Snapshot(body) => encode_snapshot(signer, body, out)?,
            Self::NotUnderstood { label, body } => {
                if LogLabel::parse(label).is_some() {
                    return Err("a known label has a typed body");
                }
                out.extend_from_slice(body);
            }
        }
        Ok(())
    }

    pub(crate) fn decode(label: &str, signer: NodeKey, bytes: &[u8]) -> Result<Self, &'static str> {
        let Some(known) = LogLabel::parse(label) else {
            return Ok(Self::NotUnderstood {
                label: label.to_owned(),
                body: bytes.to_vec(),
            });
        };
        let mut reader = Reader::new(bytes);
        let body = match known {
            LogLabel::Create => reader.hex32().map(|salt| Self::Create { salt }),
            LogLabel::Grant => decode_grant(&mut reader)?.map(Self::Grant),
            LogLabel::Data => return decode_data(reader),
            LogLabel::Proposal => {
                let one_time_public = reader.hex32().ok_or("the body is not complete")?;
                return Ok(Self::Proposal {
                    one_time_public,
                    sealed: reader.rest().to_vec(),
                });
            }
            LogLabel::Heads => decode_heads(&mut reader)?.map(Self::Heads),
            LogLabel::Snapshot => decode_snapshot(signer, &mut reader)?.map(Self::Snapshot),
        };
        let body = body.ok_or("the body is not complete")?;
        if reader.is_empty() {
            Ok(body)
        } else {
            Err("bytes follow the body")
        }
    }
}

fn encode_grant(body: &GrantBody, out: &mut Vec<u8>) -> Result<(), &'static str> {
    match body.grantee {
        Grantee::Any => out.extend_from_slice(Hex32::ZERO.as_bytes()),
        Grantee::Member(key) if key == Hex32::ZERO => {
            return Err("a grantee of zero bytes is the public grantee, not a member");
        }
        Grantee::Member(key) => out.extend_from_slice(key.as_bytes()),
    }
    out.push(body.role.wire_byte());
    out.extend_from_slice(&body.until_ms.to_be_bytes());
    out.extend_from_slice(&body.renew_until_ms.unwrap_or(0).to_be_bytes());
    Ok(())
}

fn decode_grant(reader: &mut Reader<'_>) -> Result<Option<GrantBody>, &'static str> {
    let (Some(grantee), Some(role), Some(until_ms), Some(renew)) =
        (reader.hex32(), reader.u8(), reader.u64(), reader.u64())
    else {
        return Ok(None);
    };
    let role = match role {
        0 => Role::Read,
        1 => Role::Submit,
        2 => Role::Write,
        _ => return Err("the role is not read, submit or write"),
    };
    Ok(Some(GrantBody {
        grantee: if grantee == Hex32::ZERO {
            Grantee::Any
        } else {
            Grantee::Member(grantee)
        },
        role,
        until_ms,
        renew_until_ms: (renew != 0).then_some(renew),
    }))
}

fn decode_data(mut reader: Reader<'_>) -> Result<FrameBody, &'static str> {
    let flags = reader.u8().ok_or("the body is not complete")?;
    if flags & !(FLAG_FILE | FLAG_PROPOSAL) != 0 {
        return Err("a flag bit that has no meaning is set");
    }
    let mut optional = |flag: u8| {
        if flags & flag == 0 {
            Ok(None)
        } else {
            reader.hex32().map(Some).ok_or("the body is not complete")
        }
    };
    let file = optional(FLAG_FILE)?;
    let proposal = optional(FLAG_PROPOSAL)?;
    Ok(FrameBody::Data {
        file,
        proposal,
        sealed: reader.rest().to_vec(),
    })
}

fn encode_heads(heads: &[DeviceHead], out: &mut Vec<u8>) -> Result<(), &'static str> {
    if heads.is_empty() || heads.len() > HEADS_MAX {
        return Err("a heads body holds 1 to 256 heads");
    }
    out.extend_from_slice(&(heads.len() as u16).to_be_bytes());
    for head in heads {
        out.extend_from_slice(head.device_id.as_bytes());
        out.extend_from_slice(&head.writer_seq.to_be_bytes());
        out.extend_from_slice(head.entry_hash.as_bytes());
    }
    Ok(())
}

fn decode_heads(reader: &mut Reader<'_>) -> Result<Option<Vec<DeviceHead>>, &'static str> {
    let Some(count) = reader.u16().map(usize::from) else {
        return Ok(None);
    };
    if count == 0 || count > HEADS_MAX {
        return Err("a heads body holds 1 to 256 heads");
    }
    let mut heads = Vec::with_capacity(count);
    for _ in 0..count {
        let (Some(device_id), Some(writer_seq), Some(entry_hash)) =
            (reader.hex32(), reader.u64(), reader.hex32())
        else {
            return Ok(None);
        };
        heads.push(DeviceHead {
            device_id,
            writer_seq,
            entry_hash,
        });
    }
    Ok(Some(heads))
}

fn positions_in_order(owner: NodeKey, through: &[SnapshotThrough]) -> bool {
    through.len() <= SNAPSHOT_POSITIONS_MAX
        && through
            .windows(2)
            .all(|pair| pair[0].stream_id(owner) < pair[1].stream_id(owner))
        && through
            .iter()
            .all(|position| position.writer_key() != Some(owner))
}

const SNAPSHOT_ORDER: &str =
    "a snapshot names at most 1024 distinct streams, ascending by signer and stream";

fn encode_snapshot(
    owner: NodeKey,
    body: &SnapshotBody,
    out: &mut Vec<u8>,
) -> Result<(), &'static str> {
    if !positions_in_order(owner, &body.through) {
        return Err(SNAPSHOT_ORDER);
    }
    out.extend_from_slice(body.manifest_sha256.as_bytes());
    out.extend_from_slice(&body.manifest_bytes.to_be_bytes());
    out.extend_from_slice(&(body.through.len() as u16).to_be_bytes());
    for position in &body.through {
        let stream = position.stream_id(owner);
        out.extend_from_slice(stream.node_key.as_bytes());
        out.extend_from_slice(stream.device_id.as_bytes());
        out.extend_from_slice(&position.writer_seq.to_be_bytes());
        out.extend_from_slice(position.entry_hash.as_bytes());
        out.extend_from_slice(&position.order.to_be_bytes());
    }
    Ok(())
}

fn decode_snapshot(
    owner: NodeKey,
    reader: &mut Reader<'_>,
) -> Result<Option<SnapshotBody>, &'static str> {
    let (Some(manifest_sha256), Some(manifest_bytes), Some(count)) =
        (reader.hex32(), reader.u64(), reader.u16())
    else {
        return Ok(None);
    };
    let mut through = Vec::with_capacity(usize::from(count).min(SNAPSHOT_POSITIONS_MAX));
    for _ in 0..count {
        let (Some(node_key), Some(device_id), Some(seq), Some(id), Some(time)) = (
            reader.hex32(),
            reader.hex32(),
            reader.u64(),
            reader.hex32(),
            reader.u64(),
        ) else {
            return Ok(None);
        };
        let stream = StreamId {
            node_key,
            device_id,
        };
        through.push(SnapshotThrough::new(owner, stream, seq, id, time));
    }
    if !positions_in_order(owner, &through) {
        return Err(SNAPSHOT_ORDER);
    }
    Ok(Some(SnapshotBody {
        manifest_sha256,
        manifest_bytes,
        through,
    }))
}
