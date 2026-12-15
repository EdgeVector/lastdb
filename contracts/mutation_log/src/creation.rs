//! The creation of a database in the unified protocol.
//!
//! ```text
//! database id = SHA-256("id.database" ‖ 0x00 ‖ owner key(32) ‖ salt(32))
//! ```
//!
//! A database is created by one `log.create` frame: signed by the owner, on the creation
//! stream (`00…00`), at seq 1, with no previous entry and no cited entry, and with the salt as
//! its body. The frame proves the owner: the database id is a hash of the signer and the salt,
//! so no other signer and no other salt give that id. There is no database key and no creation
//! proof.
//!
//! The typed entry of a creation is [`crate::SignedEntry::Creation`], authored with
//! [`crate::author_creation`].

use app_identity_crypto::SigningKey;

use crate::frame::{author_frame, Frame, FrameHeader, CREATION_STREAM};
use crate::frame_body::FrameBody;
use crate::ids::{DatabaseId, Hex32, NodeKey};
use crate::labels::LogLabel;
use crate::unified::{database_id, FrameError};
use crate::versions::{needs, Version, FIRST_UNIFIED_VERSION};

/// The `time` of a creation frame that must be the same bytes on every device of the owner:
/// today's order value of such a creation.
pub const CREATION_TIME: u64 = 1;

/// The `written_by` of a creation frame. A creation must be the same bytes whichever LastDB
/// signs it, on every device of the owner and after every upgrade, so it does not carry the
/// version of the build: it carries the version in which the unified protocol first ships.
pub const CREATION_WRITTEN_BY: Version = FIRST_UNIFIED_VERSION;

/// Why a frame is not the creation of its database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CreationError {
    /// The frame is not a `log.create` frame.
    #[error("the frame is not a log.create frame")]
    NotCreate,
    /// The database is not `SHA-256("id.database" ‖ 0x00 ‖ signer ‖ salt)`.
    #[error("the database id is not the id of this owner and salt")]
    DatabaseId,
    /// The frame is not the first entry of the creation stream, or it cites an entry.
    #[error("a creation is the first entry of the creation stream and cites nothing")]
    Position,
}

/// The creation frame of the database of `owner` with `salt`, and the database id.
///
/// The frame is the same bytes on every run and on every build: Ed25519 signing is
/// deterministic, the time is [`CREATION_TIME`], `needs` is the table value of the label and
/// `written_by` is [`CREATION_WRITTEN_BY`].
pub fn author_creation(
    owner: &SigningKey,
    salt: Hex32,
) -> Result<(DatabaseId, Vec<u8>), FrameError> {
    let signer = NodeKey::from_bytes(owner.verifying_key().to_bytes());
    let database = database_id(&signer, &salt);
    let header = FrameHeader {
        signer,
        database,
        stream: CREATION_STREAM,
        seq: 1,
        prev: Hex32::ZERO,
        time: CREATION_TIME,
        needs: needs(LogLabel::Create),
        written_by: CREATION_WRITTEN_BY,
        seen: Vec::new(),
    };
    let frame = author_frame(owner, &header, &FrameBody::Create { salt })?;
    Ok((database, frame))
}

/// Check that a verified frame is the creation of its database, and return the owner.
pub fn check_creation(frame: &Frame) -> Result<NodeKey, CreationError> {
    let FrameBody::Create { salt } = &frame.body else {
        return Err(CreationError::NotCreate);
    };
    let header = &frame.header;
    if header.database != database_id(&header.signer, salt) {
        return Err(CreationError::DatabaseId);
    }
    let first = header.stream == CREATION_STREAM
        && header.seq == 1
        && header.prev == Hex32::ZERO
        && header.seen.is_empty();
    if !first {
        return Err(CreationError::Position);
    }
    Ok(header.signer)
}
