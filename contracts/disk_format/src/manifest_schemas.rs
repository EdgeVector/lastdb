//! `schemars` JSON Schema collector and normalizer for `disk-format.manifest.json`.

use schemars::JsonSchema;
use serde_json::Value;

use crate::{dto_home, dto_ops, dto_store, dto_store_replay, dto_sync, dto_upgrade};

/// Root container referencing every canonical on-disk JSON DTO so a single
/// `schemars::schema_for!` run emits all named schemas under `$defs`.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct DiskFormatSchemas {
    // Operational & checkpoint files (`dto_ops`)
    shutdown_flush_receipt: dto_ops::ShutdownFlushReceipt,
    upgrade_history_entry: dto_ops::UpgradeHistoryEntry,
    upgrade_probe: dto_upgrade::UpgradeProbe,
    upgrade_handoff: dto_upgrade::UpgradeHandoff,
    upgrade_step_reply: dto_upgrade::UpgradeStepReply,
    upgrade_record_stored: dto_upgrade::UpgradeRecordStored,
    ops_history_sample: dto_ops::OpsHistorySample,
    cas_delete_intent_file: dto_ops::CasDeleteIntentFile,
    node_cleanup_file: dto_ops::NodeCleanupFile,
    local_file_refs_catalog_file: dto_ops::LocalFileRefsCatalogFile,

    // Sync, snapshot, reclaim, and usage sidecar files (`dto_sync`)
    async_op_error_file: dto_sync::AsyncOpErrorFile,
    snapshot_result_file: dto_sync::AsyncOpResultFile<dto_sync::SnapshotReportFile>,
    reclaim_result_file: dto_sync::AsyncOpResultFile<dto_sync::ReclaimLastFile>,
    snapshot_known_file: dto_sync::SnapshotKnownFile,
    reclaim_last_file: dto_sync::ReclaimLastFile,
    reclaim_due_file: dto_sync::ReclaimDueFile,
    reclaim_named_file: dto_sync::ReclaimNamedFile,
    reclaim_named_stored_file: dto_sync::ReclaimNamedStoredFile,
    cloud_usage_file: dto_sync::CloudUsageFile,
    birth_material_file: dto_sync::BirthMaterialFile,
    snapshot_last_file: dto_sync::SnapshotLastFile,
    snapshot_base_file: dto_sync::SnapshotBaseFile,
    catch_up_mark_file: dto_sync::CatchUpMarkFile,

    // Home sidecar files (`dto_home`)
    database_registry_file: dto_home::DatabaseRegistryFile,
    app_grants_catalog_file: dto_home::AppGrantsCatalogFile,
    saved_cloud_credentials_file: dto_home::SavedCloudCredentialsFile,
    private_lists_file: dto_home::PrivateListsFile,
    managed_app_receipt_file: dto_home::ManagedAppReceiptFile,
    dependency_transaction_entry_file: dto_home::DependencyTransactionEntryFile,
    stored_registry_list_file: dto_home::StoredRegistryListFile,
    native_backup_registration_file: dto_home::NativeBackupRegistrationFile,
    origin_app_file: dto_home::OriginAppFile,
    tarball_manifest_file: dto_home::TarballManifestFile,

    // Store KV row schemas (`dto_store` + `dto_store_replay`)
    stored_record_row: dto_store::StoredRecordRow,
    inline_file_row: dto_store::InlineFileRow,
    applied_delete_row: dto_store::AppliedDeleteRow,
    record_delete_ledger_row: dto_store::RecordDeleteLedgerRow,
    alternate_entry_row: dto_store::AlternateEntryRow,
    author_clock_row: dto_store::AuthorClockRow,
    change_feed_row: dto_store::ChangeFeedRow,
    spool_state_row: dto_store::SpoolStateRow,
    spool_entry_meta_row: dto_store::SpoolEntryMetaRow,
    accepted_body_row: dto_store::AcceptedBodyRow<'static>,
    local_author_row: dto_store::LocalAuthorRow,
    replay_stream_head_row: dto_store::ReplayStreamHeadRow,
    schema_retention_policy_row: dto_store::SchemaRetentionPolicyRow,
    replay_stamp_row: dto_store_replay::ReplayStampRow,
    replay_creation_row: dto_store_replay::ReplayCreationRow,
    saved_replay_fields_row: dto_store_replay::SavedReplayFieldsRow,
    key_work_row: dto_store_replay::KeyWorkRow,
    schema_state_row: dto_store_replay::SchemaStateRow,
    schema_retention_age_row: dto_store_replay::SchemaRetentionAgeRow,
    schema_retention_hash_partition_row: dto_store_replay::SchemaRetentionHashPartitionRow,
    share_mine_row: dto_store_replay::ShareMineRow,
    share_stub_row: dto_store_replay::ShareStubRow,
    field_meta_stamps_row: dto_store_replay::FieldMetaStampsRow,
    schema_replay_field_winners_row: dto_store_replay::SchemaReplayFieldWinnersRow,
}

/// Emit all normalized on-disk JSON schemas keyed by Rust type name.
pub(super) fn schemas_section() -> Value {
    let root = serde_json::to_value(schemars::schema_for!(DiskFormatSchemas))
        .expect("disk format JSON schemas serialize");
    let mut defs = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for schema in defs.values_mut() {
        normalize(schema);
    }
    Value::Object(defs)
}

fn normalize(value: &mut Value) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    if let Some(Value::String(target)) = obj.get_mut("$ref") {
        for prefix in ["#/$defs/", "#/definitions/"] {
            if let Some(name) = target.strip_prefix(prefix) {
                *target = format!("#/schemas/{name}");
                break;
            }
        }
    }
    for key in ["properties", "$defs", "definitions"] {
        if let Some(Value::Object(map)) = obj.get_mut(key) {
            for child in map.values_mut() {
                normalize(child);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = obj.get_mut(key) {
            normalize(child);
        }
    }
    for key in ["anyOf", "oneOf", "allOf", "prefixItems"] {
        if let Some(Value::Array(items)) = obj.get_mut(key) {
            for child in items {
                normalize(child);
            }
        }
    }
}
