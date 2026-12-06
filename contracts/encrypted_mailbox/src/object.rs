//! Object header and the `header ‖ ciphertext` envelope.

use serde::{Deserialize, Serialize};

use crate::{
    ContractError, Millis, ObjectAddress, MAX_DELIVER_OBJECT_BYTES, MAX_MAILBOX_OBJECT_BYTES,
    OBJECT_VERSION,
};

/// Smallest ciphertext this crate will treat as a seal trailer.
pub const MIN_CIPHERTEXT_BYTES: usize = 16;

/// `kind` in an object header.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    /// An invite request or join, sealed to the other node.
    Mailbox,
    /// A deliver body sealed with the link key.
    #[serde(rename = "deliver")]
    DeliverObject,
}

impl ObjectKind {
    /// Largest sealed object of this kind.
    #[must_use]
    pub const fn max_bytes(self) -> usize {
        match self {
            Self::Mailbox => MAX_MAILBOX_OBJECT_BYTES,
            Self::DeliverObject => MAX_DELIVER_OBJECT_BYTES,
        }
    }
}

/// Clear header that precedes the seal. Its canonical JSON is the seal's associated data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectHeader {
    /// Always [`OBJECT_VERSION`].
    pub version: u16,
    /// Mailbox or deliver.
    pub kind: ObjectKind,
    /// Address the object was written to.
    pub address: ObjectAddress,
    /// When the sender built this object, as a canonical decimal string.
    pub issued_at_ms: Millis,
}

impl ObjectHeader {
    /// Version and a non-zero issue time.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.version == OBJECT_VERSION && self.issued_at_ms.get() != 0 {
            Ok(())
        } else {
            Err(ContractError::Invalid("object.header"))
        }
    }
}

/// One object split into its header and the untouched seal bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedObject<'a> {
    /// Parsed header.
    pub header: ObjectHeader,
    /// Bytes after the canonical header. The existing seal, not opened here.
    pub ciphertext: &'a [u8],
}

/// Canonical header JSON. Callers pass this as the seal's associated data.
pub fn associated_data(header: &ObjectHeader) -> Result<Vec<u8>, ContractError> {
    header.check()?;
    canonical_header(header)
}

/// `canonical header ‖ ciphertext`, within the kind's size cap.
pub fn join_object(header: &ObjectHeader, ciphertext: &[u8]) -> Result<Vec<u8>, ContractError> {
    header.check()?;
    if ciphertext.len() < MIN_CIPHERTEXT_BYTES {
        return Err(ContractError::Invalid("object.seal"));
    }
    let mut bytes = associated_data(header)?;
    bytes.extend_from_slice(ciphertext);
    if bytes.len() > header.kind.max_bytes() {
        return Err(ContractError::Invalid("object.size"));
    }
    Ok(bytes)
}

/// Split an object whose header is exactly canonical JSON.
pub fn split_object(bytes: &[u8]) -> Result<SealedObject<'_>, ContractError> {
    if bytes.first() != Some(&b'{') {
        return Err(ContractError::Invalid("object.header"));
    }
    let mut stream = serde_json::Deserializer::from_slice(bytes).into_iter::<ObjectHeader>();
    let Some(Ok(header)) = stream.next() else {
        return Err(ContractError::Invalid("object.header"));
    };
    let end = stream.byte_offset();
    header.check()?;
    if &bytes[..end] != canonical_header(&header)?.as_slice() {
        return Err(ContractError::Invalid("object.header"));
    }
    let ciphertext = &bytes[end..];
    if ciphertext.len() < MIN_CIPHERTEXT_BYTES || bytes.len() > header.kind.max_bytes() {
        return Err(ContractError::Invalid("object.size"));
    }
    Ok(SealedObject { header, ciphertext })
}

pub(crate) fn require_placed(
    header: &ObjectHeader,
    kind: ObjectKind,
    address: ObjectAddress,
) -> Result<(), ContractError> {
    header.check()?;
    if header.kind == kind && header.address == address {
        Ok(())
    } else {
        Err(ContractError::Invalid("object.header"))
    }
}

pub(crate) fn require_fresh(
    issued_at_ms: u64,
    prior_issued_at_ms: Option<u64>,
) -> Result<(), ContractError> {
    if prior_issued_at_ms.is_some_and(|prior| issued_at_ms <= prior) {
        Err(ContractError::Invalid("object.stale"))
    } else {
        Ok(())
    }
}

fn canonical_header(header: &ObjectHeader) -> Result<Vec<u8>, ContractError> {
    let value = serde_json::to_value(header).map_err(|_| ContractError::Encoding)?;
    app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)
}
