//! Sealed payloads: namespace constant and opener trait.
//!
//! The owner of a personal database and every member of a shared database sign
//! entries whose content only holders of the database read key may read. The
//! payload of such an entry is sealed before it is signed, and the entry names
//! the fixed namespace [`SEALED_NAMESPACE`] instead of the schema. The relay and
//! every other reader see only that namespace and the length of the ciphertext.
//! This crate holds no keys and does no cryptography.
//!
//! Shared data and schema entries pack the real namespace in front of the
//! payload bytes before sealing, so the schema name never appears on the wire.

use std::fmt::Debug;

use crate::entry::EntryHeader;

/// The namespace every sealed data and schema entry carries on the wire.
pub const SEALED_NAMESPACE: &str = "sealed";

/// Opens the sealed payload of an entry.
///
/// The implementation binds the ciphertext to the position of the entry, so a
/// payload that was moved to another position does not open.
pub trait SealOpener: Send + Sync + Debug {
    /// The plaintext of `sealed` for the entry with this header, or `None` when
    /// it does not open.
    fn open(&self, header: &EntryHeader, sealed: &[u8]) -> Option<Vec<u8>>;
}

/// Pack a namespace and its bytes so both travel inside the sealed payload.
pub fn pack_hiding_namespace(namespace: &str, bytes: &[u8]) -> Result<Vec<u8>, &'static str> {
    let count = u16::try_from(namespace.len()).map_err(|_| "namespace is too long")?;
    let mut out = Vec::with_capacity(usize::from(count) + bytes.len() + 2);
    out.extend_from_slice(&count.to_be_bytes());
    out.extend_from_slice(namespace.as_bytes());
    out.extend_from_slice(bytes);
    Ok(out)
}

/// Split the packed form produced by [`pack_hiding_namespace`].
pub fn unpack_hiding_namespace(bytes: &[u8]) -> Option<(String, Vec<u8>)> {
    let count = usize::from(u16::from_be_bytes(bytes.get(..2)?.try_into().ok()?));
    let name = std::str::from_utf8(bytes.get(2..2 + count)?)
        .ok()?
        .to_owned();
    if name.is_empty() || name.len() > 128 {
        return None;
    }
    Some((name, bytes.get(2 + count..)?.to_vec()))
}
