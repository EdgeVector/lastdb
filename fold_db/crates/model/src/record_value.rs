//! One complete stored record, its external addresses, file markers, and record stamp.

use crate::keys::KeyValue;
use crate::portable_mutation::record_replacement::{
    RecordReplacement, CREATED_BY_META_KEY, UPDATED_BY_META_KEY,
};
use crate::portable_mutation::{Position, Stamp};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub use crate::portable_mutation::record_replacement::RecordMetadata as RecordMeta;
pub use crate::portable_mutation::Stamp as RecordStamp;

pub const RECORD_VALUE_VERSION: u8 = disk_format::versions::RECORD_VALUE_VERSION;
pub const MAX_RECORD_BYTES: usize = disk_format::versions::MAX_RECORD_BYTES;
pub const MAX_INLINE_FILE_BYTES: usize = disk_format::versions::MAX_INLINE_FILE_BYTES;
pub const MAX_INLINE_LABEL_BYTES: usize = disk_format::versions::MAX_INLINE_LABEL_BYTES;
pub const MAX_INLINE_STORED_BYTES: usize = disk_format::versions::MAX_INLINE_STORED_BYTES;
pub const RECORD_TOO_LARGE_HINT: &str = "A record holds every field of one key, and its \
    encoded value must fit the 64 KiB record cap. Store large bytes as the record's one file, \
    or write a list that grows as one record per entry in a HashRange schema \
    (hash = partition, range = entry key).";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileMarker {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    pub size_bytes: u64,
    pub sha256: String,
}

impl FileMarker {
    #[must_use]
    pub fn has_valid_hash(&self) -> bool {
        self.sha256.len() == 64
            && self
                .sha256
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }

    #[must_use]
    pub fn fits_inline(&self) -> bool {
        let ok = |s: &Option<String>| s.as_ref().is_none_or(|l| l.len() <= MAX_INLINE_LABEL_BYTES);
        self.has_valid_hash()
            && ok(&self.name)
            && ok(&self.media_type)
            && usize::try_from(self.size_bytes).is_ok_and(|n| n <= MAX_INLINE_FILE_BYTES)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InlineFile {
    pub marker: FileMarker,
    pub data: String,
}

impl InlineFile {
    pub fn bytes(&self) -> Result<Vec<u8>, String> {
        let bytes = STANDARD
            .decode(self.data.as_bytes())
            .map_err(|e| format!("inline file data is invalid base64: {e}"))?;
        (bytes.len() as u64 == self.marker.size_bytes
            && crate::keys::canonical::hex::sha256_hex(&bytes) == self.marker.sha256)
            .then_some(bytes)
            .ok_or_else(|| "inline file bytes differ from their marker".into())
    }

    #[must_use]
    pub fn is_well_formed(&self) -> bool {
        self.marker.fits_inline()
            && usize::try_from(self.marker.size_bytes)
                .is_ok_and(|size| self.data.len() == size.div_ceil(3) * 4)
    }

    pub fn encode(&self) -> Result<Vec<u8>, String> {
        if !self.is_well_formed() {
            return Err("the inline file has an invalid marker, size or encoding".into());
        }
        let encoded = serde_json::to_vec(self).map_err(|e| format!("encode inline file: {e}"))?;
        if encoded.len() > MAX_INLINE_STORED_BYTES {
            return Err("the encoded inline file exceeds its stored bound".into());
        }
        Ok(encoded)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() > MAX_INLINE_STORED_BYTES {
            return Err("an inline file row exceeds its bound".into());
        }
        let file: Self =
            serde_json::from_slice(bytes).map_err(|e| format!("inline file row format: {e}"))?;
        if !file.is_well_formed() {
            return Err("the inline file has an invalid marker, size or encoding".into());
        }
        file.bytes()?;
        Ok(file)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum InlineWrite {
    Put(InlineFile),
    Clear,
}

impl Stamp {
    #[must_use]
    pub fn revision(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(disk_format::crypto::RECORD_REVISION_DOMAIN);
        hash.update(self.authored_at_ms.to_be_bytes());
        hash.update(self.position.source_stream.as_str().as_bytes());
        hash.update(self.position.sequence.to_be_bytes());
        format!("{:x}", hash.finalize())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordValueError {
    Format(String),
}

impl std::fmt::Display for RecordValueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Format(detail) => write!(f, "invalid record value: {detail}"),
        }
    }
}

impl std::error::Error for RecordValueError {}

/// A value that an older build wrote and this build only reads past: the
/// per-record values of named alternate keys. It is kept nowhere and is never
/// written (every field of this type is `skip_serializing`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DroppedOnRead;

impl<'de> Deserialize<'de> for DroppedOnRead {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        serde::de::IgnoredAny::deserialize(d).map(|_| Self)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredRecord {
    pub v: u8,
    pub key: KeyValue,
    /// A value an older build stored for a named alternate key. It is read
    /// and dropped, never written, and nothing reads it.
    #[serde(default, rename = "alternates", skip_serializing)]
    #[allow(dead_code)]
    old_alternates: DroppedOnRead,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Value>,
    pub stamp: RecordStamp,
    /// Lowercase hex node key. On disk this is `meta.metadata["created_by"]`.
    /// It is not a field of the stored struct: an older build rejects one it does not know.
    #[serde(skip)]
    pub created_by: Option<String>,
    /// Lowercase hex node key of the writer of this revision. On disk, `updated_by` in the same map.
    #[serde(skip)]
    pub updated_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<RecordMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<FileMarker>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_version: Option<Position>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_file: Option<FileMarker>,
    #[serde(skip)]
    pub deleted: bool,
}

impl StoredRecord {
    #[must_use]
    pub fn replacement(
        value: RecordReplacement,
        stamp: RecordStamp,
        before: Option<&Self>,
        keep_file: bool,
    ) -> Self {
        let file_version = value.file.as_ref().map(|marker| {
            before
                .filter(|r| keep_file && r.file.as_ref() == Some(marker))
                .and_then(|r| r.file_version.clone())
                .unwrap_or_else(|| stamp.position.clone())
        });
        Self {
            v: RECORD_VALUE_VERSION,
            key: value.target.key,
            old_alternates: DroppedOnRead,
            fields: value.fields,
            stamp,
            created_by: None,
            updated_by: None,
            meta: value.metadata,
            file: value.file,
            file_version,
            inline_file: value.inline_file,
            deleted: false,
        }
    }

    /// The address of this record under the key of one marked field of
    /// `schema`, computed from the record. `None` is a record with no entry
    /// under the key, or a name the schema does not mark.
    #[must_use]
    pub fn alternate_address(
        &self,
        schema: &crate::schema::types::Schema,
        name: &str,
    ) -> Option<KeyValue> {
        let keys = schema.record_keys.as_ref()?;
        let fields = keys.alternates.get(name)?.fields.as_ref()?;
        let primary = (self.key.hash.as_deref()?, self.key.range.as_deref());
        let (hash, range) = fields.address(schema, &self.fields, primary)?;
        Some(KeyValue::new(Some(hash), Some(range)))
    }

    #[must_use]
    pub fn is_live(&self) -> bool {
        !self.deleted
    }

    #[must_use]
    pub fn written_at(&self) -> Option<u64> {
        self.is_live()
            .then(|| self.stamp.authored_at_ms.saturating_mul(1_000_000))
    }

    pub fn erased(stamp: RecordStamp) -> Self {
        Self {
            v: RECORD_VALUE_VERSION,
            key: KeyValue::default(),
            old_alternates: DroppedOnRead,
            fields: BTreeMap::new(),
            stamp,
            created_by: None,
            updated_by: None,
            meta: None,
            file: None,
            file_version: None,
            inline_file: None,
            deleted: true,
        }
    }

    pub fn encode_uncapped(&self) -> Result<Vec<u8>, RecordValueError> {
        self.validate_structure()?;
        let wire = self.authors_in_meta();
        serde_json::to_vec(&wire).map_err(|e| RecordValueError::Format(e.to_string()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, RecordValueError> {
        let mut record: Self =
            serde_json::from_slice(bytes).map_err(|e| RecordValueError::Format(e.to_string()))?;
        record.authors_from_meta();
        record.validate_structure()?;
        Ok(record)
    }

    /// Put the node-owned author fields into the meta map for the bytes on disk.
    /// The in-memory record keeps the fields and does not keep the keys in the map.
    /// A serde round trip has to start from this copy: the fields themselves are skipped.
    pub fn authors_in_meta(&self) -> Self {
        let mut wire = self.clone();
        if let Some(meta) = wire.meta.as_mut() {
            meta.metadata.remove(CREATED_BY_META_KEY);
            meta.metadata.remove(UPDATED_BY_META_KEY);
        }
        if self.created_by.is_some() || self.updated_by.is_some() {
            let meta = wire.meta.get_or_insert_with(|| RecordMeta {
                source_file_name: None,
                metadata: BTreeMap::new(),
            });
            if let Some(created_by) = &self.created_by {
                meta.metadata
                    .insert(CREATED_BY_META_KEY.to_owned(), created_by.clone());
            }
            if let Some(updated_by) = &self.updated_by {
                meta.metadata
                    .insert(UPDATED_BY_META_KEY.to_owned(), updated_by.clone());
            }
        } else if wire
            .meta
            .as_ref()
            .is_some_and(|meta| meta.source_file_name.is_none() && meta.metadata.is_empty())
        {
            wire.meta = None;
        }
        wire
    }

    /// Move `created_by` and `updated_by` out of the meta map into the skipped fields.
    pub fn authors_from_meta(&mut self) {
        let Some(mut meta) = self.meta.take() else {
            return;
        };
        self.created_by = meta.metadata.remove(CREATED_BY_META_KEY);
        self.updated_by = meta.metadata.remove(UPDATED_BY_META_KEY);
        if meta.source_file_name.is_some() || !meta.metadata.is_empty() {
            self.meta = Some(meta);
        }
    }

    fn validate_structure(&self) -> Result<(), RecordValueError> {
        if self.v != RECORD_VALUE_VERSION
            || self.deleted
            || self.key.hash.as_deref().is_none_or(str::is_empty)
            || self.stamp.position.validate().is_err()
        {
            return Err(RecordValueError::Format(
                "invalid record version, address or stamp".into(),
            ));
        }
        if self.file.is_some() != self.file_version.is_some()
            || self.file.as_ref().is_some_and(|f| !f.has_valid_hash())
            || self.file_version.as_ref().is_some_and(|ver| {
                ver.validate().is_err()
                    || (ver.source_stream == self.stamp.position.source_stream
                        && ver.sequence > self.stamp.position.sequence)
            })
        {
            return Err(RecordValueError::Format(
                "the file marker has an invalid digest or version".into(),
            ));
        }
        if self.inline_file.as_ref().is_some_and(|f| !f.fits_inline()) {
            return Err(RecordValueError::Format(
                "the inline file marker has an invalid digest, label or size".into(),
            ));
        }
        Ok(())
    }
}

pub use crate::author_clock;
