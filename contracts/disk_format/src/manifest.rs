//! Machine-readable manifest generator for `contracts/snapshots/disk-format.manifest.json`.

use serde_json::{json, Value};

use crate::{binary, crypto, versions};

/// Marker recorded in `generated_by` so CI diff tools identify crate-generated manifests.
pub const GENERATED_MARK: &str = "Generated from the disk_format crate";

pub(super) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

pub(super) fn ascii_or_hex(bytes: &[u8]) -> Value {
    json!({
        "utf8": String::from_utf8_lossy(bytes),
        "hex": hex(bytes),
    })
}

fn versions_section() -> Value {
    json!({
        "home_format": versions::HOME_FORMAT,
        "record_node_bytes": ascii_or_hex(versions::RECORD_NODE_BYTES),
        "retired_shared_node_bytes": ascii_or_hex(versions::RETIRED_SHARED_NODE_BYTES),
        "record_profile": versions::RECORD_PROFILE,
        "key_format_value": ascii_or_hex(versions::KEY_FORMAT_VALUE),
        "record_value_version": versions::RECORD_VALUE_VERSION,
        "identity_hash_algo_version": versions::IDENTITY_HASH_ALGO_VERSION,
        "spool_state_version": versions::SPOOL_STATE_VERSION,
        "accepted_body_version": versions::ACCEPTED_BODY_VERSION,
        "registry_format": versions::REGISTRY_FORMAT,
        "app_grants_version": versions::APP_GRANTS_VERSION,
        "private_lists_version": versions::PRIVATE_LISTS_VERSION,
        "native_backup_registration_version": versions::NATIVE_BACKUP_REGISTRATION_VERSION,
        "local_file_refs_version": versions::LOCAL_FILE_REFS_VERSION,
        "cas_delete_intent_version": versions::CAS_DELETE_INTENT_VERSION,
        "node_cleanup_version": versions::NODE_CLEANUP_VERSION,
        "shutdown_flush_ready_version": versions::SHUTDOWN_FLUSH_READY_VERSION,
        "envelope": {
            "version": versions::ENVELOPE_VERSION,
            "nonce_size": versions::ENVELOPE_NONCE_SIZE,
            "tag_size": versions::ENVELOPE_TAG_SIZE,
            "min_size": versions::MIN_ENVELOPE_SIZE,
            "overhead": versions::ENVELOPE_OVERHEAD,
            "at_rest_enc_binary_prefix": versions::AT_REST_ENC_BINARY_PREFIX
        },
        "caps": {
            "max_record_file_bytes": versions::MAX_RECORD_FILE_BYTES,
            "max_record_bytes": versions::MAX_RECORD_BYTES,
            "max_inline_file_bytes": versions::MAX_INLINE_FILE_BYTES,
            "max_inline_label_bytes": versions::MAX_INLINE_LABEL_BYTES,
            "max_inline_stored_bytes": versions::MAX_INLINE_STORED_BYTES,
            "replay_record_headroom_bytes": versions::REPLAY_RECORD_HEADROOM_BYTES,
            "max_alternate_entries": versions::MAX_ALTERNATE_ENTRIES,
            "changes_keep": versions::CHANGES_KEEP,
            "max_ordering_ms": versions::MAX_ORDERING_MS
        }
    })
}

fn binary_formats_section() -> Value {
    json!({
        "run_home_descriptor": {
            "file": binary::RUN_HOME_MARKER,
            "magic": ascii_or_hex(binary::RUN_HOME_MAGIC),
            "version": binary::RUN_HOME_VERSION,
            "bytes": binary::RUN_HOME_BYTES
        },
        "encrypted_frame": {
            "magic": ascii_or_hex(&binary::FRAME_MAGIC),
            "version": binary::FRAME_VERSION,
            "flag_zstd": binary::FRAME_FLAG_ZSTD,
            "header_size": binary::FRAME_HEADER_SIZE,
            "tag_size": binary::FRAME_TAG_SIZE,
            "min_encoded_len": binary::FRAME_MIN_ENCODED_LEN,
            "len_bytes": binary::FRAME_LEN_BYTES,
            "max_decompressed_bytes": binary::FRAME_MAX_DECOMPRESSED_BYTES
        },
        "run_file": {
            "suffix": binary::RUN_SUFFIX,
            "footer_magic": ascii_or_hex(&binary::RUN_FOOTER_MAGIC),
            "footer_version": binary::RUN_FOOTER_VERSION,
            "footer_bytes": binary::RUN_FOOTER_BYTES,
            "index_counter_base": binary::RUN_INDEX_COUNTER_BASE,
            "top_counter": binary::RUN_TOP_COUNTER,
            "max_key_bytes": binary::MAX_RUN_KEY_BYTES,
            "max_value_bytes": binary::MAX_RUN_VALUE_BYTES,
            "max_top_bytes": binary::MAX_TOP_BYTES,
            "max_index_entries": binary::MAX_INDEX_ENTRIES,
            "block_bytes": binary::RUN_BLOCK_BYTES,
            "index_bytes": binary::RUN_INDEX_BYTES,
            "bloom_bits_per_key": binary::BLOOM_BITS_PER_KEY,
            "bloom_probes": binary::BLOOM_PROBES,
            "max_filter_bytes": binary::MAX_FILTER_BYTES
        },
        "current_manifest": {
            "file": binary::CURRENT_FILE,
            "runs_dir": binary::RUNS_DIR,
            "magic": ascii_or_hex(binary::CURRENT_MAGIC),
            "max_levels": binary::MAX_LEVELS,
            "max_level_runs": binary::MAX_LEVEL_RUNS,
            "max_bytes": binary::MAX_CURRENT_BYTES
        },
        "commit_log": {
            "dir": binary::COMMIT_LOG_DIR,
            "suffix": binary::COMMIT_LOG_SUFFIX,
            "file_bytes": binary::COMMIT_LOG_FILE_BYTES,
            "max_files": binary::COMMIT_LOG_MAX_FILES,
            "max_payload": binary::COMMIT_LOG_MAX_PAYLOAD
        },
        "authenticated_checkpoints": {
            "cas_delete": {
                "file": binary::CAS_DELETE_FILE,
                "magic": ascii_or_hex(binary::CAS_DELETE_MAGIC),
                "max_bytes": binary::CAS_DELETE_MAX_BYTES
            },
            "node_cleanup": {
                "file": binary::NODE_CLEANUP_FILE,
                "magic": ascii_or_hex(binary::NODE_CLEANUP_MAGIC),
                "max_bytes": binary::NODE_CLEANUP_MAX_BYTES
            }
        }
    })
}

fn crypto_domains_section() -> Value {
    json!({
        "kdf": {
            "content_key_salt": ascii_or_hex(crypto::CONTENT_KEY_SALT),
            "content_key_info": ascii_or_hex(crypto::CONTENT_KEY_INFO),
            "home_key_label": ascii_or_hex(crypto::HOME_KEY_LABEL),
            "cas_key_label": ascii_or_hex(crypto::CAS_KEY_LABEL),
            "local_file_refs_key_info": ascii_or_hex(crypto::LOCAL_FILE_REFS_KEY_INFO),
            "frame_key_info": ascii_or_hex(crypto::FRAME_KEY_INFO),
            "file_dek_salt": ascii_or_hex(crypto::FILE_DEK_SALT),
            "file_dek_info_prefix": ascii_or_hex(crypto::FILE_DEK_INFO_PREFIX),
            "file_nonce_salt": ascii_or_hex(crypto::FILE_NONCE_SALT),
            "file_nonce_info": ascii_or_hex(crypto::FILE_NONCE_INFO),
            "owned_content_domain": ascii_or_hex(crypto::OWNED_CONTENT_DOMAIN),
            "personal_db_key_info": ascii_or_hex(crypto::PERSONAL_DB_KEY_INFO),
            "personal_birth_salt_info": ascii_or_hex(crypto::PERSONAL_BIRTH_SALT_INFO),
            "personal_birth_device_info": ascii_or_hex(crypto::PERSONAL_BIRTH_DEVICE_INFO),
            "owned_birth_device_prefix": ascii_or_hex(crypto::OWNED_BIRTH_DEVICE_PREFIX),
            "owned_snapshot_device_prefix": ascii_or_hex(crypto::OWNED_SNAPSHOT_DEVICE_PREFIX),
            "keyed_seed_prefix": ascii_or_hex(crypto::KEYED_SEED_PREFIX),
            "keyed_salt_prefix": ascii_or_hex(crypto::KEYED_SALT_PREFIX),
            "proposal_owner_seal_domain": ascii_or_hex(crypto::PROPOSAL_OWNER_SEAL_DOMAIN),
            "share_recipient_x25519_info": ascii_or_hex(crypto::SHARE_RECIPIENT_X25519_INFO),
            "app_publisher_key_info": ascii_or_hex(crypto::APP_PUBLISHER_KEY_INFO),
            "credentials_recovery_device_id_info": ascii_or_hex(crypto::CREDENTIALS_RECOVERY_DEVICE_ID_INFO),
            "field_blind_key_domain": ascii_or_hex(crypto::FIELD_BLIND_KEY_DOMAIN),
            "storage_hash_prefix": ascii_or_hex(crypto::STORAGE_HASH_PREFIX)
        },
        "aead_and_proof": {
            "local_file_refs_aad": ascii_or_hex(crypto::LOCAL_FILE_REFS_AAD),
            "content_key_proof_key": ascii_or_hex(crypto::CONTENT_KEY_PROOF_KEY),
            "content_key_proof_value": ascii_or_hex(crypto::CONTENT_KEY_PROOF_VALUE)
        },
        "hash_and_wire_tags": {
            "record_space_domain": ascii_or_hex(crypto::RECORD_SPACE_DOMAIN),
            "alternate_key_domain": ascii_or_hex(crypto::ALTERNATE_KEY_DOMAIN),
            "alternate_key_work_id": crypto::ALTERNATE_KEY_WORK_ID,
            "record_revision_domain": ascii_or_hex(crypto::RECORD_REVISION_DOMAIN),
            "schema_identity_domain": ascii_or_hex(crypto::SCHEMA_IDENTITY_DOMAIN),
            "portable_schema_def_domain": ascii_or_hex(crypto::PORTABLE_SCHEMA_DEF_DOMAIN),
            "replay_schema_replace_domain": ascii_or_hex(crypto::REPLAY_SCHEMA_REPLACE_DOMAIN),
            "replay_schema_drop_domain": ascii_or_hex(crypto::REPLAY_SCHEMA_DROP_DOMAIN),
            "key_comparison_tag": crypto::KEY_COMPARISON_TAG,
            "key_comparison_prefix": crypto::KEY_COMPARISON_PREFIX,
            "query_cursor_prefix": crypto::QUERY_CURSOR_PREFIX,
            "alternate_cursor_prefix": crypto::ALTERNATE_CURSOR_PREFIX,
            "share_contact_domain": ascii_or_hex(crypto::SHARE_CONTACT_DOMAIN),
            "share_contact_prefix": crypto::SHARE_CONTACT_PREFIX,
            "share_link_prefix": crypto::SHARE_LINK_PREFIX
        }
    })
}

/// Build the complete canonical LastDB Disk Format manifest JSON document.
#[must_use]
pub fn disk_format_manifest() -> Value {
    json!({
        "manifest_version": 1,
        "generated_by": format!(
            "{GENERATED_MARK} by `cargo run -p disk_format --features schema --bin disk-format-manifest`. Do not edit: change the definitions under `contracts/disk_format`."
        ),
        "versions": versions_section(),
        "binary_formats": binary_formats_section(),
        "crypto_domains": crypto_domains_section(),
        "layout": crate::manifest_sections::layout_section(),
        "kv": crate::manifest_sections::kv_section(),
        "schemas": crate::manifest_schemas::schemas_section()
    })
}
