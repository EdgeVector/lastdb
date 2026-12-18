//! Product-owned definitions of the format 16 whole-record home.

pub(crate) mod metadata;
pub(crate) mod records;
pub(crate) mod schemas;

pub(crate) use current_keys::families::RECORD_FILE_PREFIX;

use crate::schema::types::{
    field::{FilterUtils, HashRangeFilter},
    KeyValue, SchemaError,
};
use crate::storage::{error::StorageResult, StorageError};
use lastdb_model::field_key_codec::FieldKeyCodec;
use lastdb_model::field_key_id::ALTERNATE_ENTRY_PREFIX;
use lastdb_model::hex::sha256_hex;
use lastdb_model::kind_partition::exact_prefix_bounds;
use lastdb_model::record_space::RECORD_PREFIX;
use lastdb_model::record_value::MAX_RECORD_BYTES;

pub const HOME_FORMAT: u32 = disk_format::versions::HOME_FORMAT;
pub const HOME_MIN_READER: u32 = disk_format::versions::HOME_MIN_READER;
pub const HOME_FORMAT_BYTES: &[u8] = disk_format::versions::HOME_FORMAT_BYTES;
pub const ACCEPTED_HOME_FORMAT_BYTES: &[u8] = disk_format::versions::ACCEPTED_HOME_FORMAT_BYTES;
pub const LAYOUT_BYTES: &[u8] = disk_format::versions::LAYOUT_BYTES;
pub const RETIRED_SHARED_DIR: &str = disk_format::layout::RETIRED_SHARED_DIR;
pub(in crate::storage) const RECORD_PROFILE: u16 = disk_format::versions::RECORD_PROFILE;

pub const LAYOUT_FILE: &str = disk_format::layout::LAYOUT_FILE;
pub const HOME_FORMAT_FILE: &str = disk_format::layout::HOME_FORMAT_FILE;
pub const RETIRED_NODE_MARKER: &str = disk_format::layout::RETIRED_NODE_MARKER;
pub const RUN_DIR: &str = disk_format::layout::RUN_DIR;
pub const CAS_DIR: &str = disk_format::layout::CAS_DIR;
pub(in crate::storage) const CREATION_INTENT: &str = disk_format::layout::CREATION_INTENT;
pub(in crate::storage) const STAGED_LAYOUT_FILE: &str = disk_format::layout::STAGED_LAYOUT_FILE;
pub(in crate::storage) const STAGED_HOME_FORMAT_FILE: &str =
    disk_format::layout::STAGED_HOME_FORMAT_FILE;
pub(in crate::storage) const STORE_RECORDS_LABEL: &str = disk_format::crypto::STORE_RECORDS_LABEL;
pub(in crate::storage) const STORE_BLOBS_LABEL: &str = disk_format::crypto::STORE_BLOBS_LABEL;
/// The codec of one field key: its blind key is `derive(read key, "key.blind", field key id)`.
#[must_use]
pub(crate) fn field_key_codec(
    node_key: &[u8; 32],
    field_key_id: &str,
    range_profile: schema_types::field_range_profile::FieldRangeProfile,
) -> lastdb_model::field_key_codec::FieldKeyCodec {
    lastdb_model::field_key_codec::FieldKeyCodec::from_blind_key(
        unified_crypto::derive(
            node_key,
            disk_format::crypto::KEY_BLIND,
            field_key_id.as_bytes(),
        ),
        range_profile,
    )
}

/// Device-only derived data in a store's `data/`: never uploaded, never restored, safe to delete.
pub const LOCAL_DIR: &str = disk_format::layout::LOCAL_DIR;

pub(crate) const MAIN_NAMESPACE: &str = disk_format::kv::MAIN_NAMESPACE;
pub(crate) const METADATA_NAMESPACE: &str = disk_format::kv::METADATA_NAMESPACE;
pub(in crate::storage::format) use crate::schema::types::author_clock::mutation_author_clock_key;
pub(crate) const SCHEMAS_NAMESPACE: &str = disk_format::kv::SCHEMAS_NAMESPACE;
pub(crate) const SCHEMA_STATES_NAMESPACE: &str = disk_format::kv::SCHEMA_STATES_NAMESPACE;
pub(crate) const CAS_COLLECTION: &str = disk_format::kv::CAS_COLLECTION;
pub(in crate::storage) const RECORDS_COLLECTION: &str = disk_format::kv::RECORDS_COLLECTION;
pub(in crate::storage) const REGISTRY: &str = disk_format::kv::REGISTRY_COLLECTION;

pub(crate) const RETENTION_POLICY_KEY_PREFIX: &str = disk_format::kv::RETENTION_POLICY_KEY_PREFIX;
pub(crate) const RETENTION_HASH_PARTITION_KEY_PREFIX: &str =
    disk_format::kv::RETENTION_HASH_PARTITION_KEY_PREFIX;
pub(crate) const RETENTION_AGE_KEY_PREFIX: &str = disk_format::kv::RETENTION_AGE_KEY_PREFIX;
pub(crate) const RETENTION_AGE_LATEST_PREFIX: &str = disk_format::kv::RETENTION_AGE_LATEST_PREFIX;

pub(crate) const CURRENT_KEY_FORMAT_KEY: &str = disk_format::kv::CURRENT_KEY_FORMAT_KEY;
pub(crate) const DELETE_AUDIT_FAMILY: &str = disk_format::kv::DELETE_AUDIT_FAMILY;
pub(crate) const SCHEMA_RELEASE_ROWS: usize = 512;
pub const MAX_ALTERNATE_ENTRIES: usize = disk_format::versions::MAX_ALTERNATE_ENTRIES;
pub(in crate::storage) use lastdb_model::field_key_codec::KEY_FORMAT as CURRENT_KEY_FORMAT_VALUE;

pub use disk_format::dto_store::AlternateEntryRow as AlternateEntry;
pub use disk_format::dto_store::RecordDeleteLedgerRow as RecordDeleteLedgerEntry;

#[derive(Clone, Debug)]
pub(crate) struct RecordAddress {
    pub(in crate::storage::format) encoded: String,
    pub(in crate::storage::format) key: KeyValue,
}

impl RecordAddress {
    pub(crate) fn new(
        codec: &FieldKeyCodec,
        space: &str,
        key: &KeyValue,
    ) -> Result<Self, SchemaError> {
        let hash = key
            .hash
            .as_deref()
            .ok_or_else(|| SchemaError::InvalidData("a record key requires a hash".into()))?;
        codec
            .api_record_key(space, hash, key.range.as_deref().unwrap_or_default())
            .map(|encoded| Self {
                encoded,
                key: key.clone(),
            })
            .map_err(|e| SchemaError::InvalidData(format!("invalid record key: {e}")))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.encoded
    }

    pub(crate) fn into_string(self) -> String {
        self.encoded
    }
}

impl AsRef<str> for RecordAddress {
    fn as_ref(&self) -> &str {
        &self.encoded
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct AlternateAddress {
    pub(in crate::storage::format) encoded: String,
}

impl AlternateAddress {
    pub(crate) fn new(
        codec: &FieldKeyCodec,
        field_key: &str,
        key: &KeyValue,
        primary: &RecordAddress,
    ) -> Result<Self, SchemaError> {
        let prefix = alternate_range_key(codec, field_key, key)?;
        Ok(Self {
            encoded: format!("{prefix}\0{}", sha256_hex(&primary.encoded)),
        })
    }

    pub(crate) fn into_string(self) -> String {
        self.encoded
    }
}

fn alternate_range_key(
    codec: &FieldKeyCodec,
    field_key: &str,
    key: &KeyValue,
) -> Result<String, SchemaError> {
    let hash = key.hash.as_deref().unwrap_or_default();
    let range = key.range.as_deref().unwrap_or_default();
    codec
        .api_hash_range_member_prefix(field_key, hash, range)
        .map(|suffix| format!("{ALTERNATE_ENTRY_PREFIX}{suffix}"))
        .map_err(|_| {
            SchemaError::InvalidData("alternate key coordinate has an invalid type".into())
        })
}

pub(crate) fn alternate_bounds(
    codec: &FieldKeyCodec,
    field_key: &str,
    filter: &HashRangeFilter,
) -> Result<(String, String), SchemaError> {
    let invalid = |msg: &str| SchemaError::InvalidData(msg.into());
    let encode = |hash: &str, range: &str| {
        alternate_range_key(
            codec,
            field_key,
            &KeyValue::new(Some(hash.into()), Some(range.into())),
        )
    };
    match filter {
        HashRangeFilter::HashRangeKey { hash, range } => {
            Ok(exact_prefix_bounds(&format!("{}\0", encode(hash, range)?)))
        }
        HashRangeFilter::HashKey(hash) => codec
            .api_hash_range_scan_prefix_for_hash(field_key, hash)
            .map(|prefix| exact_prefix_bounds(&format!("{ALTERNATE_ENTRY_PREFIX}{prefix}")))
            .map_err(|_| invalid("invalid alternate hash")),
        HashRangeFilter::HashRangePrefix { hash, prefix } => {
            codec
                .require_text_range_prefix()
                .map_err(|_| invalid("prefix needs text field"))?;
            let start = encode(hash, prefix)?;
            let end = FilterUtils::create_prefix_end(&start)?;
            Ok((start, end))
        }
        HashRangeFilter::HashRangeRange { hash, start, end } => {
            Ok((encode(hash, start)?, encode(hash, end)?))
        }
        HashRangeFilter::HashRangeKeys(_) => Err(invalid(
            "alternate reads require an exact key or a range under one hash",
        )),
    }
}

pub(in crate::storage::format) mod inline_files {
    use crate::storage::{error::StorageResult, KvMutation, StorageError};
    use lastdb_model::record_value::InlineFile;

    pub(in crate::storage::format) const INLINE_FILE_FAMILY: &str =
        disk_format::kv::INLINE_FILE_FAMILY;

    pub(in crate::storage::format) fn put(
        rec: &str,
        file: &InlineFile,
    ) -> StorageResult<KvMutation> {
        Ok(KvMutation::put(
            address(rec),
            lastdb_model::record_value::encode_inline_file(file).map_err(StorageError::invalid)?,
        ))
    }

    pub(in crate::storage::format) fn delete(rec: &str) -> KvMutation {
        KvMutation::delete(address(rec))
    }

    pub(in crate::storage::format) fn address(rec: &str) -> String {
        format!("{INLINE_FILE_FAMILY}:{rec}")
    }
}

/// Extra bytes allowed when replaying a remote signed record whose relay stream name,
/// multi-digit sequence, or author metadata (`created_by` / `updated_by`) exceeds the
/// local author stamp length on the originating device.
const REPLAY_RECORD_HEADROOM_BYTES: usize = disk_format::versions::REPLAY_RECORD_HEADROOM_BYTES;

pub(in crate::storage) fn require_final_record_sizes<'a>(
    max_body_bytes: usize,
    replaying: bool,
    records: impl Iterator<Item = (&'a str, &'a str, usize)>,
) -> StorageResult<()> {
    let limit = if replaying {
        MAX_RECORD_BYTES + REPLAY_RECORD_HEADROOM_BYTES
    } else {
        MAX_RECORD_BYTES
    };
    if max_body_bytes > limit {
        for (collection, key, size) in records {
            if collection == RECORDS_COLLECTION && key.starts_with(RECORD_PREFIX) && size > limit {
                return Err(StorageError::RecordTooLarge { size, limit });
            }
        }
    }
    Ok(())
}

pub(crate) mod content_key_proof {
    use crate::crypto::at_rest::{
        open_at_rest_bounded, seal_at_rest_raw, AT_REST_ENC_BINARY_PREFIX,
    };
    use crate::storage::StorageError;

    pub(crate) const KEY: &[u8] = disk_format::crypto::CONTENT_KEY_PROOF_KEY;
    pub(crate) use super::METADATA_NAMESPACE as NAMESPACE;
    const VALUE: &[u8] = disk_format::crypto::CONTENT_KEY_PROOF_VALUE;

    pub(crate) fn create(key: &[u8; 32]) -> Result<Vec<u8>, StorageError> {
        seal_at_rest_raw(key, VALUE)
            .map_err(|e| StorageError::EncryptionError(format!("content key proof: {e}")))
    }

    pub(crate) fn verify(key: &[u8; 32], stored: &[u8]) -> Result<(), StorageError> {
        if !stored.starts_with(AT_REST_ENC_BINARY_PREFIX.as_bytes()) {
            return Err(StorageError::EncryptionError(
                "content key proof is not a binary encrypted value".into(),
            ));
        }
        let plain = open_at_rest_bounded(key, stored, 4096)
            .map_err(|e| StorageError::EncryptionError(format!("content key proof: {e}")))?;
        (plain == VALUE)
            .then_some(())
            .ok_or_else(|| StorageError::EncryptionError("content key proof differs".into()))
    }
}

pub(crate) mod current_keys {
    use crate::storage::{error::StorageResult, StorageError};
    use lastdb_model::field_key_codec::decode_hash_range_suffix;
    use lastdb_model::field_key_id::{is_canonical_field_key_id, ALTERNATE_ENTRY_PREFIX};
    use lastdb_model::record_space::RECORD_PREFIX;

    pub(in crate::storage) const JOURNAL_RETIRED: &str = "a portable journal key is retired";
    pub(in crate::storage) const META_PFX: &[&str] = disk_format::kv::RETIRED_META_PREFIXES;
    const FAMILIES: &[&str] = disk_format::kv::RECORD_FAMILIES;

    pub(crate) mod families {
        use lastdb_model::{
            hex::sha256_hex, portable_mutation::Position, record_space::RECORD_PREFIX,
        };

        pub(crate) const RECORD_FILE_PREFIX: &str = disk_format::kv::RECORD_FILE_PREFIX;

        pub(crate) fn record_file_path(
            record: &str,
            version: &Position,
        ) -> super::StorageResult<String> {
            let space = record
                .strip_prefix(RECORD_PREFIX)
                .and_then(|rest| rest.split(':').next())
                .filter(|space| !space.is_empty())
                .ok_or_else(|| super::unsupported("a record file path needs a record key"))?;
            let hash = sha256_hex(record);
            Ok(format!(
                "{RECORD_FILE_PREFIX}{space}:{hash}:{}:{:020}",
                version.source_stream, version.seq
            ))
        }
    }

    pub(crate) fn validate(namespace: &str, key: &[u8]) -> StorageResult<()> {
        let is_journal = std::str::from_utf8(key).is_ok_and(|text| match namespace {
            super::METADATA_NAMESPACE => META_PFX.iter().any(|prefix| text.starts_with(prefix)),
            super::MAIN_NAMESPACE => text.starts_with(disk_format::kv::RETIRED_ADE_PREFIX),
            _ => false,
        });
        if is_journal {
            return Err(StorageError::RetiredFormat(JOURNAL_RETIRED));
        }
        if namespace != super::MAIN_NAMESPACE {
            return Ok(());
        }
        let key = std::str::from_utf8(key).map_err(|_| unsupported("non-UTF-8 main key"))?;
        if key == super::CURRENT_KEY_FORMAT_KEY {
            return Ok(());
        }
        if !FAMILIES.contains(&key.split([':', '\0']).next().unwrap_or_default()) {
            return Err(unsupported("unknown key family"));
        }
        let rest = if let Some(rec) = key
            .strip_prefix(disk_format::kv::APPLIED_DELETE_FAMILY)
            .or_else(|| key.strip_prefix(disk_format::kv::INLINE_FILE_FAMILY))
            .and_then(|s| s.strip_prefix(':'))
        {
            Some(
                rec.strip_prefix(RECORD_PREFIX)
                    .ok_or_else(|| unsupported("invalid ad/fi key"))?,
            )
        } else {
            key.strip_prefix(ALTERNATE_ENTRY_PREFIX)
                .or_else(|| key.strip_prefix(RECORD_PREFIX))
        };
        if let Some(rest) = rest {
            let (field_key, suffix) = rest
                .split_once(':')
                .ok_or_else(|| unsupported("invalid field key"))?;
            if !is_canonical_field_key_id(field_key) || decode_hash_range_suffix(suffix).is_none() {
                return Err(unsupported("invalid field key"));
            }
        }
        Ok(())
    }

    fn unsupported(reason: &str) -> StorageError {
        StorageError::invalid(format!(
            "unsupported key format: {reason}; start with a fresh home"
        ))
    }
}

pub(crate) mod read {
    pub(crate) type ReadStore = crate::storage::disk_pack::PackKvStore;
}
