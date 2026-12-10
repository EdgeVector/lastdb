//! Layout and KV sections of `contracts/snapshots/disk-format.manifest.json`.

use serde_json::{json, Value};

use crate::manifest::{ascii_or_hex, hex};
use crate::{kv, layout};

pub(super) fn layout_section() -> Value {
    json!({
        "modes": {
            "dir_octal": format!("{:#o}", layout::DIR_MODE),
            "private_file_octal": format!("{:#o}", layout::PRIVATE_FILE_MODE)
        },
        "home_entries": home_entries_section(),
        "database_entries": {
            "data_dir": layout::DATABASE_DATA_DIR,
            "restore_dir": layout::DATABASE_RESTORE_DIR,
            "restore_suffix": layout::DATABASE_RESTORE_SUFFIX,
            "restore_moving_file": layout::RESTORE_MOVING_FILE,
            "prearm_ready": layout::PREARM_READY_FILE,
            "prearm_staging": layout::PREARM_STAGING_FILE,
            "prearm_source_frontier": layout::PREARM_SOURCE_FRONTIER_FILE
        },
        "apps_root_entries": {
            "private_lists_file": layout::PRIVATE_LISTS_FILE,
            "private_lists_lock_file": layout::PRIVATE_LISTS_LOCK_FILE,
            "dependency_transaction_file": layout::DEPENDENCY_TRANSACTION_FILE,
            "dependency_install_lock_file": layout::DEPENDENCY_INSTALL_LOCK_FILE,
            "managed_receipt_file": layout::MANAGED_RECEIPT_FILE,
            "tarball_manifest_file": layout::TARBALL_MANIFEST_FILE,
            "managed_install_lock_file": layout::MANAGED_INSTALL_LOCK_FILE,
            "managed_rejected_source_file": layout::MANAGED_REJECTED_SOURCE_FILE,
            "managed_last_checked_file": layout::MANAGED_LAST_CHECKED_FILE,
            "managed_step_log_file": layout::MANAGED_STEP_LOG_FILE,
            "managed_versions_dir": layout::MANAGED_VERSIONS_DIR,
            "managed_data_dir": layout::MANAGED_DATA_DIR,
            "app_registry_cache_dir": layout::APP_REGISTRY_CACHE_DIR,
            "app_registry_revocations_suffix": layout::APP_REGISTRY_REVOCATIONS_SUFFIX,
            "app_registry_rotations_suffix": layout::APP_REGISTRY_ROTATIONS_SUFFIX
        },
        "log_sync_files": log_sync_files_section(),
        "upgrade_files": {
            "config": layout::UPGRADE_CONFIG_FILE,
            "history": layout::UPGRADE_HISTORY_FILE,
            "lock": layout::UPGRADE_LOCK_FILE,
            "install_id": layout::UPGRADE_INSTALL_ID_FILE,
            "rejected": layout::UPGRADE_REJECTED_FILE,
            "setup_pending": layout::UPGRADE_SETUP_PENDING_FILE,
            "list_cache_dir": layout::UPGRADE_LIST_CACHE_DIR,
            "release_file": layout::UPGRADE_RELEASE_FILE,
            "before_adopt_file": layout::UPGRADE_BEFORE_ADOPT_FILE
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
            "accepted_files_dir": layout::ACCEPTED_FILES_DIR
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

fn home_entries_section() -> Value {
    json!({
        "identity_key": layout::IDENTITY_KEY_FILE,
        "home_lock": layout::HOME_LOCK_FILE,
        "metadata_never_index": layout::METADATA_NEVER_INDEX_FILE,
        "shutdown_flush_ready": layout::SHUTDOWN_FLUSH_READY_FILE,
        "last_boot_error": layout::LAST_BOOT_ERROR_FILE,
        "cloud_credentials": layout::CLOUD_CREDENTIALS_FILE,
        "developer_api_key": layout::DEVELOPER_API_KEY_FILE,
        "origin_app": layout::ORIGIN_APP_FILE,
        "app_grants": layout::APP_GRANTS_FILE,
        "telemetry_opt_in": layout::TELEMETRY_OPT_IN_FILE,
        "recovery_phrase": layout::RECOVERY_PHRASE_FILE,
        "native_backup_device_id": layout::NATIVE_BACKUP_DEVICE_ID_FILE,
        "native_backup_lock": layout::NATIVE_BACKUP_LOCK_FILE,
        "native_backup_pending": layout::NATIVE_BACKUP_PENDING_FILE,
        "native_backup_registration": layout::NATIVE_BACKUP_REGISTRATION_FILE,
        "databases_dir": layout::DATABASES_DIR,
        "registry_file": layout::REGISTRY_FILE,
        "log_sync_dir": layout::LOG_SYNC_DIR,
        "device_id_file": layout::DEVICE_ID_FILE,
        "log_sync_wake_file": layout::LOG_SYNC_WAKE_FILE,
        "log_sync_pairing_session_file": layout::LOG_SYNC_PAIRING_SESSION_FILE,
        "log_sync_pairing_new_stores_file": layout::LOG_SYNC_PAIRING_NEW_STORES_FILE,
        "ops_history_dir": layout::OPS_HISTORY_DIR,
        "ops_history_file_prefix": layout::OPS_HISTORY_FILE_PREFIX,
        "ops_history_file_suffix": layout::OPS_HISTORY_FILE_SUFFIX,
        "logs_dir": layout::LOGS_DIR,
        "programs_dir": layout::PROGRAMS_DIR,
        "upgrade_dir": layout::UPGRADE_DIR,
        "mailbox_disabled": layout::MAILBOX_DISABLED_FILE,
        "mailbox_invites_dir": layout::MAILBOX_INVITES_DIR,
        "mailbox_requests_dir": layout::MAILBOX_REQUESTS_DIR,
        "mailbox_joins_dir": layout::MAILBOX_JOINS_DIR,
        "mailbox_grant_suffix": layout::MAILBOX_GRANT_SUFFIX,
        "mailbox_join_suffix": layout::MAILBOX_JOIN_SUFFIX,
        "mailbox_upload_suffix": layout::MAILBOX_UPLOAD_SUFFIX
    })
}

fn log_sync_files_section() -> Value {
    json!({
        "birth": layout::LOG_SYNC_BIRTH_FILE,
        "cloud_usage": layout::LOG_SYNC_CLOUD_USAGE_FILE,
        "incoming_dir": layout::LOG_SYNC_INCOMING_DIR,
        "snapshot_last": layout::LOG_SYNC_SNAPSHOT_LAST_FILE,
        "snapshot_known": layout::LOG_SYNC_SNAPSHOT_KNOWN_FILE,
        "snapshot_request": layout::LOG_SYNC_SNAPSHOT_REQUEST_FILE,
        "snapshot_result": layout::LOG_SYNC_SNAPSHOT_RESULT_FILE,
        "snapshot_error": layout::LOG_SYNC_SNAPSHOT_ERROR_FILE,
        "snapshot_unverified": layout::LOG_SYNC_SNAPSHOT_UNVERIFIED_FILE,
        "snapshot_erase": layout::LOG_SYNC_SNAPSHOT_ERASE_FILE,
        "reclaim_due": layout::LOG_SYNC_RECLAIM_DUE_FILE,
        "reclaim_last": layout::LOG_SYNC_RECLAIM_LAST_FILE,
        "reclaim_named": layout::LOG_SYNC_RECLAIM_NAMED_FILE,
        "reclaim_request": layout::LOG_SYNC_RECLAIM_REQUEST_FILE,
        "reclaim_result": layout::LOG_SYNC_RECLAIM_RESULT_FILE,
        "reclaim_error": layout::LOG_SYNC_RECLAIM_ERROR_FILE,
        "restore_pending": layout::LOG_SYNC_RESTORE_PENDING_FILE,
        "restore_own_dir": layout::LOG_SYNC_RESTORE_OWN_DIR,
        "restore_own_entry_suffix": layout::LOG_SYNC_RESTORE_OWN_ENTRY_SUFFIX,
        "restore_own_file_suffix": layout::LOG_SYNC_RESTORE_OWN_FILE_SUFFIX
    })
}

pub(super) fn kv_section() -> Value {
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
            "metadata": metadata_prefixes_section(),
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

fn metadata_prefixes_section() -> Value {
    json!({
        "replay_winner": kv::REPLAY_WINNER_PREFIX,
        "replay_winner_schema_fields": kv::REPLAY_WINNER_SCHEMA_FIELDS_PREFIX,
        "replay_file_winner": kv::REPLAY_FILE_WINNER_PREFIX,
        "replay_inline_winner": kv::REPLAY_INLINE_WINNER_PREFIX,
        "replay_delete_winner": kv::REPLAY_DELETE_WINNER_PREFIX,
        "replay_fields": kv::REPLAY_FIELDS_PREFIX,
        "replay_fields_schema": kv::REPLAY_FIELDS_SCHEMA_PREFIX,
        "replay_created": kv::REPLAY_CREATED_PREFIX,
        "replay_created_schema_decl": kv::REPLAY_CREATED_SCHEMA_DECL_PREFIX,
        "replay_drop_winner": kv::REPLAY_DROP_WINNER_PREFIX,
        "replay_drop_winner_schema_fence": kv::REPLAY_DROP_WINNER_SCHEMA_FENCE_PREFIX,
        "replay_drop": kv::REPLAY_DROP_PREFIX,
        "replay_chain": kv::REPLAY_CHAIN_PREFIX,
        "replay_head": kv::REPLAY_HEAD_PREFIX,
        "replay_receipt": kv::REPLAY_RECEIPT_PREFIX,
        "signed_log": kv::SIGNED_LOG_PREFIX,
        "signed_log_max_key_bytes": kv::SIGNED_LOG_MAX_KEY_BYTES,
        "signed_log_share": {
            "birth": kv::SIGNED_LOG_SHARE_BIRTH,
            "relays": kv::SIGNED_LOG_SHARE_RELAYS,
            "heads": kv::SIGNED_LOG_SHARE_HEADS,
            "cited_prefix": kv::SIGNED_LOG_SHARE_CITED_PREFIX,
            "grant_prefix": kv::SIGNED_LOG_SHARE_GRANT_PREFIX,
            "decided_prefix": kv::SIGNED_LOG_SHARE_DECIDED_PREFIX,
            "inbox_prefix": kv::SIGNED_LOG_SHARE_INBOX_PREFIX,
            "mine_prefix": kv::SIGNED_LOG_SHARE_MINE_PREFIX
        },
        "author_clock": kv::AUTHOR_CLOCK_PREFIX,
        "changes": kv::CHANGES_PREFIX,
        "local_author_key": kv::LOCAL_AUTHOR_KEY,
        "retired_prefixes": kv::RETIRED_META_PREFIXES
    })
}
