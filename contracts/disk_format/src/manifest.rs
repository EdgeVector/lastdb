//! Machine-readable manifest generator for `contracts/snapshots/disk-format.manifest.json`.

use serde_json::{json, Value};

use crate::{binary, crypto, kv, layout, versions};

/// Marker recorded in `generated_by` so CI diff tools identify crate-generated manifests.
pub const GENERATED_MARK: &str = "Generated from the disk_format crate";

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn ascii_or_hex(bytes: &[u8]) -> Value {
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
            "changes_keep": versions::CHANGES_KEEP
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

fn layout_section() -> Value {
    json!({
        "modes": {
            "dir_octal": format!("{:#o}", layout::DIR_MODE),
            "private_file_octal": format!("{:#o}", layout::PRIVATE_FILE_MODE)
        },
        "home_entries": {
            "identity_key": layout::IDENTITY_KEY_FILE,
            "home_lock": layout::HOME_LOCK_FILE,
            "metadata_never_index": layout::METADATA_NEVER_INDEX_FILE,
            "shutdown_flush_ready": layout::SHUTDOWN_FLUSH_READY_FILE,
            "last_boot_error": layout::LAST_BOOT_ERROR_FILE,
            "cloud_credentials": layout::CLOUD_CREDENTIALS_FILE,
            "developer_api_key": layout::DEVELOPER_API_KEY_FILE,
            "app_grants": layout::APP_GRANTS_FILE,
            "telemetry_opt_in": layout::TELEMETRY_OPT_IN_FILE,
            "databases_dir": layout::DATABASES_DIR,
            "registry_file": layout::REGISTRY_FILE,
            "database_data_dir": layout::DATABASE_DATA_DIR,
            "database_restore_dir": layout::DATABASE_RESTORE_DIR,
            "restore_moving_file": layout::RESTORE_MOVING_FILE,
            "log_sync_dir": layout::LOG_SYNC_DIR,
            "device_id_file": layout::DEVICE_ID_FILE,
            "log_sync_wake_file": layout::LOG_SYNC_WAKE_FILE,
            "ops_history_dir": layout::OPS_HISTORY_DIR,
            "logs_dir": layout::LOGS_DIR,
            "programs_dir": layout::PROGRAMS_DIR,
            "upgrade_dir": layout::UPGRADE_DIR,
            "private_lists_file": layout::PRIVATE_LISTS_FILE
        },
        "log_sync_files": {
            "birth": layout::LOG_SYNC_BIRTH_FILE,
            "cloud_usage": layout::LOG_SYNC_CLOUD_USAGE_FILE,
            "incoming_dir": layout::LOG_SYNC_INCOMING_DIR,
            "snapshot_last": layout::LOG_SYNC_SNAPSHOT_LAST_FILE,
            "snapshot_known": layout::LOG_SYNC_SNAPSHOT_KNOWN_FILE,
            "snapshot_request": layout::LOG_SYNC_SNAPSHOT_REQUEST_FILE,
            "snapshot_result": layout::LOG_SYNC_SNAPSHOT_RESULT_FILE,
            "snapshot_error": layout::LOG_SYNC_SNAPSHOT_ERROR_FILE,
            "snapshot_unverified": layout::LOG_SYNC_SNAPSHOT_UNVERIFIED_FILE,
            "reclaim_due": layout::LOG_SYNC_RECLAIM_DUE_FILE,
            "reclaim_last": layout::LOG_SYNC_RECLAIM_LAST_FILE,
            "reclaim_named": layout::LOG_SYNC_RECLAIM_NAMED_FILE,
            "reclaim_request": layout::LOG_SYNC_RECLAIM_REQUEST_FILE,
            "reclaim_result": layout::LOG_SYNC_RECLAIM_RESULT_FILE,
            "reclaim_error": layout::LOG_SYNC_RECLAIM_ERROR_FILE,
            "restore_pending": layout::LOG_SYNC_RESTORE_PENDING_FILE,
            "restore_own_dir": layout::LOG_SYNC_RESTORE_OWN_DIR
        },
        "upgrade_files": {
            "config": layout::UPGRADE_CONFIG_FILE,
            "history": layout::UPGRADE_HISTORY_FILE,
            "lock": layout::UPGRADE_LOCK_FILE,
            "install_id": layout::UPGRADE_INSTALL_ID_FILE,
            "rejected": layout::UPGRADE_REJECTED_FILE,
            "setup_pending": layout::UPGRADE_SETUP_PENDING_FILE,
            "list_cache_dir": layout::UPGRADE_LIST_CACHE_DIR
        },
        "database_data_entries": {
            "node_marker": layout::NODE_MARKER,
            "staged_node_marker": layout::STAGED_NODE_MARKER,
            "creation_intent": layout::CREATION_INTENT,
            "run_dir": layout::RUN_DIR,
            "cas_dir": layout::CAS_DIR,
            "local_dir": layout::LOCAL_DIR,
            "local_file_refs_file": layout::LOCAL_FILE_REFS_FILE,
            "legacy_local_file_refs_file": layout::LEGACY_LOCAL_FILE_REFS_FILE,
            "lock_file": layout::LOCK_FILE,
            "accepted_files_dir": layout::ACCEPTED_FILES_DIR,
            "prearm_ready": layout::PREARM_READY_FILE,
            "prearm_staging": layout::PREARM_STAGING_FILE,
            "prearm_source_frontier": layout::PREARM_SOURCE_FRONTIER_FILE
        },
        "retired_paths": [
            layout::RETIRED_SHARED_DIR,
            layout::RETIRED_ACCEPTED_DIR,
            layout::RETIRED_RECEIVED_DATABASES_DIR
        ],
        "snapshot_whitelist": {
            "pieces": layout::SNAPSHOT_PIECES,
            "run_roots": layout::SNAPSHOT_RUN_ROOTS,
            "required_files": layout::SNAPSHOT_REQUIRED_FILES,
            "run_file_pattern": "(disk-run|disk-cas)/runs/<canonical-lowercase-uuid>.ldrun",
            "excluded_paths": layout::SNAPSHOT_EXCLUDED_PATHS
        }
    })
}

fn kv_section() -> Value {
    json!({
        "collections": {
            "disk_run": [
                kv::RECORDS_COLLECTION,
                kv::METADATA_NAMESPACE,
                kv::SCHEMAS_NAMESPACE,
                kv::SCHEMA_STATES_NAMESPACE,
                kv::ACCEPTED_ENTRIES_COLLECTION,
                kv::ACCEPTED_STATE_COLLECTION
            ],
            "disk_run_legacy_cleared": [
                kv::LEGACY_ACCEPTED_IDS_COLLECTION,
                kv::LEGACY_ACCEPTED_ID_ORDER_COLLECTION
            ],
            "disk_cas": [kv::CAS_COLLECTION],
            "reserved_rejected": kv::REGISTRY_COLLECTION,
            "namespace_routing": {
                kv::MAIN_NAMESPACE: kv::RECORDS_COLLECTION
            }
        },
        "prefixes": {
            "records": {
                "families": kv::RECORD_FAMILIES,
                "record": kv::RECORD_PREFIX,
                "alternate_entry": kv::ALTERNATE_ENTRY_PREFIX,
                "applied_delete_family": kv::APPLIED_DELETE_FAMILY,
                "inline_file_family": kv::INLINE_FILE_FAMILY,
                "delete_audit_family": kv::DELETE_AUDIT_FAMILY,
                "key_format_key": kv::CURRENT_KEY_FORMAT_KEY,
                "retired_prefixes": [kv::RETIRED_ADE_PREFIX]
            },
            "cas_blobs": {
                "record_file": kv::RECORD_FILE_PREFIX
            },
            "metadata": {
                "replay_winner": kv::REPLAY_WINNER_PREFIX,
                "replay_file_winner": kv::REPLAY_FILE_WINNER_PREFIX,
                "replay_inline_winner": kv::REPLAY_INLINE_WINNER_PREFIX,
                "replay_delete_winner": kv::REPLAY_DELETE_WINNER_PREFIX,
                "replay_fields": kv::REPLAY_FIELDS_PREFIX,
                "replay_created": kv::REPLAY_CREATED_PREFIX,
                "replay_drop_winner": kv::REPLAY_DROP_WINNER_PREFIX,
                "replay_drop": kv::REPLAY_DROP_PREFIX,
                "replay_chain": kv::REPLAY_CHAIN_PREFIX,
                "replay_head": kv::REPLAY_HEAD_PREFIX,
                "replay_receipt": kv::REPLAY_RECEIPT_PREFIX,
                "signed_log": kv::SIGNED_LOG_PREFIX,
                "signed_log_max_key_bytes": kv::SIGNED_LOG_MAX_KEY_BYTES,
                "author_clock": kv::AUTHOR_CLOCK_PREFIX,
                "changes": kv::CHANGES_PREFIX,
                "local_author_key": kv::LOCAL_AUTHOR_KEY,
                "retired_prefixes": kv::RETIRED_META_PREFIXES
            },
            "schema_states": {
                "catalog_scan_start_hex": hex(kv::CATALOG_STATE_SCAN_START),
                "retention_policy": ascii_or_hex(kv::RETENTION_POLICY_KEY_PREFIX.as_bytes()),
                "retention_hash_partition": ascii_or_hex(kv::RETENTION_HASH_PARTITION_KEY_PREFIX.as_bytes()),
                "retention_age": ascii_or_hex(kv::RETENTION_AGE_KEY_PREFIX.as_bytes()),
                "retention_age_latest": ascii_or_hex(kv::RETENTION_AGE_LATEST_PREFIX.as_bytes())
            },
            "accepted_state": {
                "state_key": kv::ACCEPTED_STATE_KEY
            }
        },
        "escaping": {
            "b64_key_prefix": kv::B64_KEY_PREFIX,
            "field_key_sep_byte": kv::FIELD_KEY_SEP as u32,
            "field_key_esc_byte": kv::FIELD_KEY_ESC as u32,
            "typed_key_text_end_byte": kv::TYPED_KEY_TEXT_END as u32,
            "typed_key_text_escape_byte": kv::TYPED_KEY_TEXT_ESCAPE as u32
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
        "layout": layout_section(),
        "kv": kv_section(),
        "schemas": crate::manifest_schemas::schemas_section()
    })
}
