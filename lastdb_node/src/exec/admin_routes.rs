//! Owner-only admin, storage maintenance, schema-retention, and isolated system-seed routes.
//!
//! Each route acts on the store of the database the request runs in (`Host::records`):
//! the one `/api/databases/{id}/...` names, or the default database when the path names none.

use fold_db::access::AccessContext;
use fold_db::schema::types::DeclarativeSchemaDefinition;
use fold_db::schema::SchemaRetentionPolicy;
use lastdb_api::{
    AdminShedReply, DbCleanupReply, DbCleanupRequest, DbDeleteLedgerReply, DbFlushReply,
    DbNativeStatusReply, DbNativeStatusRequest, DbSchemaRetentionAction,
    DbSchemaRetentionPartitionsReply, DbSchemaRetentionPolicyReply, DbSchemaRetentionReply,
    DbSchemaRetentionRequest, DbSchemasReply, DeleteLedgerBody, DeleteLedgerQuery, Error,
    SeedSystemSchemaReply, SeedSystemSchemaRequest, ShedOutcome,
};

use super::reply::{map_host_err, HostError};
use super::store_contract;
use crate::host::Host;

pub(super) fn require_owner(ctx: &AccessContext, msg: &'static str) -> Result<(), HostError> {
    ctx.is_owner
        .then_some(())
        .ok_or_else(|| HostError::new(lastdb_api::ErrorCode::PermissionDenied, msg))
}

pub(super) async fn admin_shed(ctx: &AccessContext, host: &Host) -> Result<AdminShedReply, Error> {
    let store = host.records().map_err(HostError::from)?;
    let rt = store.db_ops().native_runtime();
    let flush_err = rt.flush_native().await.err().map(|e| e.to_string());
    let (target_met, records_purged, purge_err) = match rt.purge_clean_memory(0) {
        Ok(r) => (flush_err.is_none() && r.target_met, r.records_purged, None),
        Err(e) => (false, 0, Some(e.to_string())),
    };
    Ok(AdminShedReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        shed: ShedOutcome {
            target_met,
            records_purged,
            error: flush_err.or(purge_err),
        },
    })
}

pub(super) async fn db_schemas(ctx: &AccessContext, host: &Host) -> Result<DbSchemasReply, Error> {
    let report = host
        .records()
        .map_err(HostError::from)?
        .db_ops()
        .schema_storage_report()
        .await
        .map_err(|e| {
            HostError::new(
                lastdb_api::ErrorCode::Internal,
                format!("db schemas failed: {e}"),
            )
        })?;
    Ok(DbSchemasReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        schema_storage: store_contract::schema_storage_report(report),
    })
}

/// `GET /api/db/cleanup`: the state of the native cleanup.
pub(super) fn db_cleanup_status(ctx: &AccessContext, host: &Host) -> Result<DbCleanupReply, Error> {
    require_owner(ctx, "native cleanup is owner-only")?;
    let rt = host
        .records()
        .map_err(HostError::from)?
        .db_ops()
        .native_runtime();
    Ok(DbCleanupReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        cleanup: store_contract::cleanup_status(rt.status_cleanup()),
    })
}

/// `POST /api/db/cleanup`: request a native cleanup.
pub(super) async fn db_cleanup_request(
    request: DbCleanupRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DbCleanupReply, Error> {
    require_owner(ctx, "native cleanup is owner-only")?;
    let rt = host
        .records()
        .map_err(HostError::from)?
        .db_ops()
        .native_runtime();
    let request_id = request
        .request_id
        .as_deref()
        .map(uuid::Uuid::parse_str)
        .transpose()
        .map_err(|e| {
            HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                format!("invalid cleanup request: {e}"),
            )
        })?;
    let cleanup = rt
        .request_native_cleanup(request_id)
        .await
        .map_err(|e| map_host_err("native cleanup request failed", e.into()))?;
    Ok(DbCleanupReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        cleanup: store_contract::cleanup_status(cleanup),
    })
}

pub(super) async fn db_flush(ctx: &AccessContext, host: &Host) -> Result<DbFlushReply, Error> {
    require_owner(ctx, "the local durability barrier is owner-only")?;
    let r = host
        .records()
        .map_err(HostError::from)?
        .db_ops()
        .native_runtime()
        .flush_native()
        .await
        .map_err(|e| {
            HostError::new(
                lastdb_api::ErrorCode::Busy,
                format!("local flush failed: {e}"),
            )
        })?;
    Ok(DbFlushReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        durable: true,
        native_flush: store_contract::native_flush(&r),
    })
}

pub(super) async fn db_native_status(
    request: DbNativeStatusRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DbNativeStatusReply, Error> {
    require_owner(ctx, "the native status route is owner-only")?;
    let rt = host
        .records()
        .map_err(HostError::from)?
        .db_ops()
        .native_runtime();
    let mut storage_diagnostics = None;
    if std::env::var("LASTDB_SNAPSHOT_TIMING")
        .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "on"))
    {
        if let Some(r) = rt
            .diagnostics_native(request.inventory)
            .await
            .map_err(|e| map_host_err("storage diagnostic failed", e.into()))?
        {
            storage_diagnostics = Some(store_contract::storage_diagnostics(&r));
        }
    }
    Ok(DbNativeStatusReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        native_disk: store_contract::native_disk(rt.status_native()),
        storage_diagnostics,
    })
}

pub(super) async fn db_delete_ledger(
    query: DeleteLedgerQuery,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DbDeleteLedgerReply, Error> {
    let limit = query.limit.unwrap_or(0);
    let rows = host
        .records()
        .map_err(HostError::from)?
        .db_ops()
        .records()
        .list_record_delete_ledger(limit)
        .await
        .map_err(|e| {
            HostError::new(
                lastdb_api::ErrorCode::Internal,
                format!("delete-ledger failed: {e}"),
            )
        })?;
    let entries: Vec<_> = rows
        .into_iter()
        .map(store_contract::delete_ledger_entry)
        .collect();
    Ok(DbDeleteLedgerReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        delete_ledger: DeleteLedgerBody {
            count: entries.len(),
            entries,
        },
    })
}

fn check_clear_expiry(
    prev: Option<&SchemaRetentionPolicy>,
    confirm: bool,
) -> Result<bool, HostError> {
    let Some(op) = prev else { return Ok(false) };
    let Some(res) = SchemaRetentionPolicy::after_operator_clear(prev) else {
        return Ok(false);
    };
    if res.ttl_seconds >= op.ttl_seconds {
        return Ok(false);
    }
    if !confirm {
        return Err(HostError::new(
            lastdb_api::ErrorCode::Conflict,
            format!(
                "clearing the operator policy of {}s puts the manifest TTL of {}s in force. existing_records_may_expire: every record older than {}s is deleted for good, a Range schema's at the next sweep.",
                op.ttl_seconds, res.ttl_seconds, res.ttl_seconds
            ),
        ));
    }
    Ok(true)
}

pub(super) async fn db_retention(
    b: DbSchemaRetentionRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DbSchemaRetentionReply, Error> {
    require_owner(ctx, "schema retention is owner-only")?;
    if b.schema.is_empty() {
        return Err(
            HostError::new(lastdb_api::ErrorCode::InvalidRequest, "schema is required").into(),
        );
    }
    let records = host.records().map_err(HostError::from)?;
    let store = records.db_ops().schemas();
    let ret_err = |e| {
        HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            format!("schema retention failed: {e}"),
        )
    };
    if b.action == DbSchemaRetentionAction::Partitions {
        let (observed_hash_partitions, next_cursor) = store
            .schema_retention_hash_partitions_page(
                &b.schema,
                b.cursor.as_deref(),
                b.limit.unwrap_or(256),
            )
            .await
            .map_err(ret_err)?;
        return Ok(DbSchemaRetentionReply::Partitions(
            DbSchemaRetentionPartitionsReply {
                ok: true,
                user_hash: ctx.user_id.clone(),
                schema: b.schema,
                observed_hash_partitions,
                next_cursor,
            },
        ));
    }
    let prev = store
        .get_schema_retention_policy(&b.schema)
        .await
        .map_err(ret_err)?;
    let mut may_expire = false;
    let policy = match b.action {
        DbSchemaRetentionAction::Get | DbSchemaRetentionAction::Partitions => prev,
        DbSchemaRetentionAction::Set => {
            let ttl_seconds = b.ttl_seconds.ok_or_else(|| {
                HostError::new(
                    lastdb_api::ErrorCode::InvalidRequest,
                    "ttl_seconds is required for set",
                )
            })?;
            store
                .set_schema_retention_policy(
                    &b.schema,
                    SchemaRetentionPolicy::operator(ttl_seconds, b.hash_partitions),
                )
                .await
                .map_err(ret_err)?;
            store
                .get_schema_retention_policy(&b.schema)
                .await
                .map_err(ret_err)?
        }
        DbSchemaRetentionAction::Clear => {
            may_expire = check_clear_expiry(prev.as_ref(), b.confirm_expire_existing)?;
            store
                .clear_schema_retention_policy(&b.schema)
                .await
                .map_err(ret_err)?;
            store
                .get_schema_retention_policy(&b.schema)
                .await
                .map_err(ret_err)?
        }
    };
    let retention_policy = policy.map(store_contract::retention_policy);
    Ok(DbSchemaRetentionReply::Policy(
        DbSchemaRetentionPolicyReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            anchor: b.schema.clone(),
            schema: b.schema,
            retention_policy,
            existing_records_may_expire: may_expire,
        },
    ))
}

pub(super) async fn seed_system(
    request: SeedSystemSchemaRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<SeedSystemSchemaReply, Error> {
    if !request.isolated_copy || !fold_db::env_flag::var_truthy("LASTDB_ISOLATED_COPY") {
        return Err(HostError::new(
            lastdb_api::ErrorCode::Conflict,
            "system seed setup requires isolated_copy=true and LASTDB_ISOLATED_COPY=1",
        )
        .into());
    }
    if request
        .schema
        .owner_app_id
        .as_deref()
        .is_some_and(|o| !o.trim().is_empty())
    {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "system seed setup requires a schema without owner_app_id",
        )
        .into());
    }
    let schema = schema_types::DeclarativeSchemaDefinition::from_declared(request.schema)
        .map(DeclarativeSchemaDefinition::from)
        .map_err(|e| {
            HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                format!("invalid system seed schema: {e}"),
            )
        })?;
    fold_db::schema::require_logical_layout(&schema.schema_type)
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::InvalidRequest, e.to_string()))?;
    schema
        .validate()
        .map_err(|e| map_host_err("system seed setup failed", e.into()))?;
    let name = schema.name.clone();
    let records = host.records().map_err(HostError::from)?;
    let mgr = records.schema_manager();
    let _write_guard = mgr.lock_schema_writes().await;
    mgr.load_schema_internal(schema)
        .await
        .map_err(|e| map_host_err("system seed setup failed", e.into()))?;
    crate::log_sync::wake_loop(&host.active_database_id());
    Ok(SeedSystemSchemaReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        system_seed_schema: name,
        source: lastdb_api::owner::SeedSourceSystem,
    })
}
