//! Native field key codec and key-space identities.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use schema_types::field_range_profile::FieldRangeProfile;
use sha2::Sha256;
use zeroize::Zeroizing;

pub const KEY_FORMAT: &[u8] = disk_format::versions::KEY_FORMAT_VALUE;
const SEP: char = disk_format::kv::FIELD_KEY_SEP;
const ESC: char = disk_format::kv::FIELD_KEY_ESC;

pub fn current_key_format(marker: &[u8]) -> bool {
    marker == KEY_FORMAT
}

#[derive(Clone)]
pub struct FieldKeyCodec {
    blind_key: Zeroizing<[u8; 32]>,
    range_profile: FieldRangeProfile,
}

impl std::fmt::Debug for FieldKeyCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FieldKeyCodec")
            .field("range_profile", &self.range_profile)
            .finish_non_exhaustive()
    }
}

impl FieldKeyCodec {
    #[must_use]
    pub fn from_node_key(
        node_key: &[u8; 32],
        field_key_id: &str,
        range_profile: FieldRangeProfile,
    ) -> Self {
        let mut extract =
            Hmac::<Sha256>::new_from_slice(disk_format::crypto::FIELD_BLIND_KEY_DOMAIN)
                .expect("HMAC accepts any key length");
        extract.update(node_key);
        let prk: Zeroizing<[u8; 32]> = Zeroizing::new(extract.finalize().into_bytes().into());
        let mut expand =
            Hmac::<Sha256>::new_from_slice(prk.as_slice()).expect("HMAC accepts any key length");
        expand.update(field_key_id.as_bytes());
        expand.update(&[1u8]);
        Self {
            blind_key: Zeroizing::new(expand.finalize().into_bytes().into()),
            range_profile,
        }
    }

    pub fn require_text_range_prefix(&self) -> Result<(), FieldKeyCodecError> {
        self.range_profile
            .require_text_prefix()
            .map_err(FieldKeyCodecError::InvalidRange)
    }

    pub fn storage_hash(
        &self,
        field_key_id: &str,
        api_hash: &str,
    ) -> Result<String, FieldKeyCodecError> {
        if api_hash.is_empty() {
            return Ok(String::new());
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(self.blind_key.as_slice())
            .expect("HMAC accepts any key length");
        mac.update(disk_format::crypto::STORAGE_HASH_PREFIX);
        mac.update(field_key_id.as_bytes());
        mac.update(b"\0");
        mac.update(api_hash.as_bytes());
        Ok(URL_SAFE_NO_PAD.encode(&mac.finalize().into_bytes()[..16]))
    }

    pub fn storage_range(&self, api_range: &str) -> Result<String, FieldKeyCodecError> {
        self.range_profile
            .encode_value(api_range)
            .map_err(FieldKeyCodecError::InvalidRange)
    }

    pub fn api_range(&self, stored: &str) -> Result<String, FieldKeyCodecError> {
        self.range_profile
            .decode_value(stored)
            .map_err(FieldKeyCodecError::InvalidRange)
    }

    pub fn api_hash_range_member_prefix(
        &self,
        field_key_id: &str,
        api_hash: &str,
        api_range: &str,
    ) -> Result<String, FieldKeyCodecError> {
        let hash = self.storage_hash(field_key_id, api_hash)?;
        let range = self.storage_range(api_range)?;
        Ok(format!(
            "{field_key_id}:{}{SEP}{}",
            escape_segment(&hash),
            escape_segment(&range)
        ))
    }

    pub fn api_hash_range_scan_prefix_for_hash(
        &self,
        field_key_id: &str,
        api_hash: &str,
    ) -> Result<String, FieldKeyCodecError> {
        let h = self.storage_hash(field_key_id, api_hash)?;
        Ok(format!("{field_key_id}:{}{SEP}", escape_segment(&h)))
    }

    pub fn api_record_key(
        &self,
        space: &str,
        api_hash: &str,
        api_range: &str,
    ) -> Result<String, FieldKeyCodecError> {
        let hash = self.storage_hash(space, api_hash)?;
        let range = self.storage_range(api_range)?;
        Ok(record_space::record_key(space, &hash, &range))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldKeyCodecError {
    InvalidRange(String),
}

impl std::fmt::Display for FieldKeyCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRange(reason) => write!(f, "invalid range key: {reason}"),
        }
    }
}

impl std::error::Error for FieldKeyCodecError {}

pub(crate) fn escape_segment(segment: &str) -> String {
    if !segment.contains([SEP, ESC]) {
        return segment.to_owned();
    }
    let mut out = String::with_capacity(segment.len() + 2);
    for c in segment.chars() {
        match c {
            SEP => out.push_str("\u{1}\u{1}"),
            ESC => out.push_str("\u{1}\u{2}"),
            other => out.push(other),
        }
    }
    out
}

#[must_use]
pub fn decode_hash_range_suffix(suffix: &str) -> Option<(String, String)> {
    let (esc, range) = suffix.split_once(SEP)?;
    if !esc.contains(ESC) {
        return Some((esc.to_owned(), range.to_owned()));
    }
    let mut hash = String::with_capacity(esc.len());
    let mut chars = esc.chars();
    while let Some(c) = chars.next() {
        if c == ESC {
            match chars.next()? {
                '\u{1}' => hash.push(SEP),
                '\u{2}' => hash.push(ESC),
                _ => return None,
            }
        } else {
            hash.push(c);
        }
    }
    Some((hash, range.to_owned()))
}

pub mod field_key_id {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use sha2::{Digest, Sha256};

    pub const ALTERNATE_ENTRY_PREFIX: &str = disk_format::kv::ALTERNATE_ENTRY_PREFIX;

    #[must_use]
    pub fn is_canonical_field_key_id(field_key_id: &str) -> bool {
        field_key_id.len() == 43
            && URL_SAFE_NO_PAD
                .decode(field_key_id)
                .is_ok_and(|d| d.len() == 32 && URL_SAFE_NO_PAD.encode(d) == field_key_id)
    }

    /// The id of the key LastDB computes for a marked field. The entries of a
    /// key are addressed by its own definition, so a change to one key moves
    /// the entries of that key only.
    #[must_use]
    pub fn alternate_field_key_id(
        schema_name: &str,
        name: &str,
        key: &schema_types::typed_key::ComputedKey,
    ) -> String {
        let bytes = serde_json::to_vec(key).expect("key fields serialize");
        let revision = format!("fields:{}", crate::keys::canonical::hex::sha256_hex(bytes));
        let mut hash = Sha256::new();
        hash.update(disk_format::crypto::ALTERNATE_KEY_DOMAIN);
        for part in [schema_name, revision.as_str(), name] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        URL_SAFE_NO_PAD.encode(hash.finalize())
    }

    /// [`alternate_field_key_id`] of the key `name` of `schema`. `None` when
    /// the schema marks no such field.
    #[must_use]
    pub fn schema_key_id(schema: &crate::schema::types::Schema, name: &str) -> Option<String> {
        let keys = schema.record_keys.as_ref()?;
        let key = keys.alternates.get(name)?.fields.as_ref()?;
        Some(alternate_field_key_id(&schema.name, name, key))
    }
}

pub mod record_space {
    use crate::field_key_codec::escape_segment;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use sha2::{Digest, Sha256};

    pub const RECORD_PREFIX: &str = disk_format::kv::RECORD_PREFIX;

    #[must_use]
    pub fn record_space_uuid(schema_name: &str) -> String {
        let mut hasher = Sha256::new();
        for part in [
            disk_format::crypto::RECORD_SPACE_DOMAIN,
            schema_name.as_bytes(),
        ] {
            crate::keys::canonical::push_field(&mut hasher, part);
        }
        URL_SAFE_NO_PAD.encode(hasher.finalize())
    }

    #[must_use]
    pub fn record_key(space: &str, storage_hash: &str, storage_range: &str) -> String {
        format!(
            "{RECORD_PREFIX}{space}:{}\0{storage_range}",
            escape_segment(storage_hash)
        )
    }

    #[must_use]
    pub fn record_hash_prefix(space: &str, storage_hash: &str) -> String {
        format!("{RECORD_PREFIX}{space}:{}\0", escape_segment(storage_hash))
    }
}
