//! The store's maintenance reports as the contract's owner reports (`lastdb_api::owner_db`).
//!
//! Each converter names every field it copies, so a field the store adds or the contract drops
//! fails to compile here instead of failing at a request. The store counts in `usize` and
//! `u32`; the contract counts in `u64`.

use disk_format::dto_store::RecordDeleteLedgerRow;
use disk_format::dto_store_replay::{KeyWorkPhaseRow, KeyWorkRow};
use fold_db::db_operations::{AlternateIndexReport, SchemaStorage, SchemaStorageReport};
use fold_db::resident::CoreWarmByteStats;
use fold_db::schema::{RetentionSource, SchemaRetentionPolicy};
use fold_db::storage::disk_pack::{
    CasDeleteRecovery, CasDeleteRecoveryOutcome, LogicalInventory, NativeCleanupBoundary,
    NativeCleanupHome, NativeCleanupPhase, NativeCleanupStatus, NativeDiskStatus,
    NativeFlushReceipt, NativeStorageDiagnostics, RunHomeDiagnostics,
};
use lastdb_api::{
    DbAlternateKeysSchema, DbAlternateKeysWork, DbAlternateKeysWorkPhase, DbCasDeleteRecovery,
    DbCasDeleteRecoveryOutcome, DbCleanupBoundary, DbCleanupHome, DbCleanupPhase, DbCleanupStatus,
    DbCoreWarmBytes, DbDeleteLedgerEntry, DbLogicalInventory, DbNativeDisk, DbNativeFlush,
    DbRetentionPolicy, DbRetentionSource, DbRunHomeDiagnostics, DbSchemaStorage,
    DbSchemaStorageReport, DbStorageDiagnostics,
};

/// A store count as the contract's `u64`. A count past `u64::MAX` cannot occur on a target whose
/// `usize` is at most 64 bits.
fn count(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// Milliseconds since the Unix epoch as the contract's `u64`. A time before the epoch is 0.
fn epoch_ms(millis: i64) -> u64 {
    u64::try_from(millis).unwrap_or(0)
}

pub(in crate::exec) fn schema_storage_report(report: SchemaStorageReport) -> DbSchemaStorageReport {
    DbSchemaStorageReport {
        measured_at_ms: epoch_ms(report.measured_at.timestamp_millis()),
        heavy: report.heavy,
        per_schema: report.per_schema.into_iter().map(schema_storage).collect(),
        total_logical_bytes: report.total_logical_bytes,
        total_records: report.total_records,
        total_record_bytes: report.total_record_bytes,
        schema_count: report.schema_count,
    }
}

fn schema_storage(storage: SchemaStorage) -> DbSchemaStorage {
    DbSchemaStorage {
        schema_name: storage.schema_name,
        display_name: storage.display_name,
        bytes: storage.bytes,
        record_count: storage.record_count,
        record_bytes: storage.record_bytes,
    }
}

pub(in crate::exec) fn native_flush(receipt: &NativeFlushReceipt) -> DbNativeFlush {
    DbNativeFlush {
        generation: receipt.generation,
        head: receipt.frontier,
        target_seq: receipt.target_sequence,
        completed_seq: receipt.completed_sequence,
    }
}

pub(in crate::exec) fn cleanup_status(status: NativeCleanupStatus) -> DbCleanupStatus {
    DbCleanupStatus {
        version: u64::from(status.version),
        request_id: status.request_id,
        phase: cleanup_phase(status.phase),
        complete: status.complete,
        scope: status.scope,
        main_home: status.main_home,
        cas_home: status.cas_home,
        requested_at_ms: status.requested_at.map(|secs| secs.saturating_mul(1000)),
        target: status.target.map(cleanup_boundary),
        completed_at_ms: status.completed_at.map(|secs| secs.saturating_mul(1000)),
        completed_through: status.completed_through.map(cleanup_boundary),
        merge_steps_since_resume: status.merge_steps_since_resume,
        main: cleanup_home(&status.main),
        cas: cleanup_home(&status.cas),
        last_error: status.last_error,
        backup_copies_excluded: status.backup_copies_excluded,
        live_cas_orphan_repair_included: status.live_cas_orphan_repair_included,
    }
}

fn cleanup_phase(phase: NativeCleanupPhase) -> DbCleanupPhase {
    match phase {
        NativeCleanupPhase::Idle => DbCleanupPhase::Idle,
        NativeCleanupPhase::Pending => DbCleanupPhase::Pending,
        NativeCleanupPhase::Running => DbCleanupPhase::Running,
        NativeCleanupPhase::WaitingForReads => DbCleanupPhase::WaitingForReads,
        NativeCleanupPhase::Retrying => DbCleanupPhase::Retrying,
        NativeCleanupPhase::RecoveryRequired => DbCleanupPhase::RecoveryRequired,
        NativeCleanupPhase::Complete => DbCleanupPhase::Complete,
    }
}

fn cleanup_boundary(boundary: NativeCleanupBoundary) -> DbCleanupBoundary {
    DbCleanupBoundary {
        main_head: boundary.main_frontier,
        cas_head: boundary.cas_frontier,
        main_generation: boundary.main_generation,
        cas_generation: boundary.cas_generation,
    }
}

/// The counters of one home. The store's flag of unsealed commits is internal and is not
/// part of the report.
fn cleanup_home(home: &NativeCleanupHome) -> DbCleanupHome {
    DbCleanupHome {
        tiered_runs: count(home.tiered_runs),
        merging_runs: count(home.merging_runs),
        held_retired_bytes: home.held_retired_bytes,
        removed_files: home.removed_files,
    }
}

pub(in crate::exec) fn native_disk(status: NativeDiskStatus) -> DbNativeDisk {
    DbNativeDisk {
        cleanup: cleanup_status(status.cleanup),
        generation: status.generation,
        head: status.frontier,
        accepted_batch: status.accepted_batch,
        accepted_batches: count(status.accepted_batches),
        accepted_seq: status.accepted_sequence,
        completed_seq: status.completed_sequence,
        writer_failed: status.writer_failed,
        cas_delete_recovery: status.cas_delete_recovery.map(cas_delete_recovery),
        warm_records: count(status.warm_records),
        core_warm_held: count(status.core_warm_held),
        core_warm_hits: status.core_warm_hits,
        core_warm_misses: status.core_warm_misses,
        core_warm_purged: status.core_warm_purged,
        core_warm_bytes: core_warm_bytes(status.core_warm_bytes),
        local_file_ref_bytes: status.local_file_ref_bytes,
    }
}

fn cas_delete_recovery(recovery: CasDeleteRecovery) -> DbCasDeleteRecovery {
    DbCasDeleteRecovery {
        outcome: match recovery.outcome {
            CasDeleteRecoveryOutcome::MainNotPublished => {
                DbCasDeleteRecoveryOutcome::MainNotPublished
            }
            CasDeleteRecoveryOutcome::Completed => DbCasDeleteRecoveryOutcome::Completed,
            CasDeleteRecoveryOutcome::AlreadyComplete => {
                DbCasDeleteRecoveryOutcome::AlreadyComplete
            }
        },
        intent_keys: recovery.intent_keys,
        main_head: recovery.main_frontier,
        cas_head_before: recovery.cas_frontier_before,
        cas_head_after: recovery.cas_frontier_after,
        intent_released: recovery.intent_released,
    }
}

fn core_warm_bytes(bytes: CoreWarmByteStats) -> DbCoreWarmBytes {
    DbCoreWarmBytes {
        limit_bytes: count(bytes.limit_bytes),
        used_bytes: count(bytes.used_bytes),
        peak_bytes: count(bytes.peak_bytes),
        record_bytes: count(bytes.record_bytes),
        purged_bytes: bytes.purged_bytes,
        over_limit_admissions: bytes.over_limit_admissions,
    }
}

pub(in crate::exec) fn storage_diagnostics(
    diagnostics: &NativeStorageDiagnostics,
) -> DbStorageDiagnostics {
    DbStorageDiagnostics {
        main: run_home_diagnostics(&diagnostics.main),
        cas: run_home_diagnostics(&diagnostics.cas),
    }
}

fn run_home_diagnostics(home: &RunHomeDiagnostics) -> DbRunHomeDiagnostics {
    DbRunHomeDiagnostics {
        generation: home.generation,
        head: home.frontier,
        inventory: home.inventory.as_ref().map(logical_inventory),
    }
}

fn logical_inventory(inventory: &LogicalInventory) -> DbLogicalInventory {
    DbLogicalInventory {
        complete: inventory.complete,
        merged_keys: inventory.merged_keys,
    }
}

pub(in crate::exec) fn delete_ledger_entry(row: RecordDeleteLedgerRow) -> DbDeleteLedgerEntry {
    DbDeleteLedgerEntry {
        verb: row.verb,
        // The ledger stores an RFC 3339 time that this node wrote; a row that does not parse
        // reports 0.
        at_ms: chrono::DateTime::parse_from_rfc3339(&row.at)
            .map_or(0, |time| epoch_ms(time.timestamp_millis())),
        caller: row.caller,
        schema: row.schema,
        key_fingerprint: row.key_fingerprint,
        records_erased: row.records_erased,
        file_records_erased: row.file_records_erased,
    }
}

pub(in crate::exec) fn retention_policy(policy: SchemaRetentionPolicy) -> DbRetentionPolicy {
    DbRetentionPolicy {
        ttl_ms: policy.ttl_ms,
        source: match policy.source {
            RetentionSource::Operator => DbRetentionSource::Operator,
            RetentionSource::Manifest => DbRetentionSource::Manifest,
        },
        overridden_manifest_ttl_ms: policy.overridden_manifest_ttl_ms,
        hash_partitions: policy.hash_partitions,
    }
}

pub(in crate::exec) fn alternate_index_schema(
    report: AlternateIndexReport,
) -> DbAlternateKeysSchema {
    DbAlternateKeysSchema {
        schema: report.schema,
        alternate_keys: count(report.alternate_keys),
        records: report.records,
        rows: report.rows,
        missing_rows: report.missing_rows,
        rows_without_record: report.rows_without_record,
        rows_not_matching: report.rows_not_matching,
        rows_deleted: report.rows_deleted,
        rows_written: report.rows_written,
        millis: report.millis,
    }
}

pub(in crate::exec) fn alternate_index_work(row: KeyWorkRow) -> DbAlternateKeysWork {
    DbAlternateKeysWork {
        id: row.id,
        schema: row.schema,
        name: row.name,
        phase: match row.phase {
            KeyWorkPhaseRow::Count => DbAlternateKeysWorkPhase::Count,
            KeyWorkPhaseRow::Rows => DbAlternateKeysWorkPhase::Rows,
            KeyWorkPhaseRow::Records => DbAlternateKeysWorkPhase::Records,
            KeyWorkPhaseRow::Remove => DbAlternateKeysWorkPhase::Remove,
        },
        after: row.after,
        done: row.done,
        total: row.total,
    }
}
