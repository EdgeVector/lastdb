//! Owner-only admin, storage maintenance, schema-retention, and isolated system-seed routes.
//!
//! Each route acts on the store of the database the request runs in (`Host::records`):
//! the one `/api/databases/{id}/...` names, or the default database when the path names none.

use fold_db::access::AccessContext;
use fold_db::schema::types::DeclarativeSchemaDefinition;
use fold_db::schema::SchemaRetentionPolicy;
use lastdb_api::{
    AdminShedReply, DbCleanupReply, DbCleanupRequest, DbDeleteLedgerReply, DbFlushReply,
    DbNativeStatusReply, DbNativeStatusRequest, DbSchemaRetentionPartitionsReply,
    DbSchemaRetentionPolicyReply, DbSchemaRetentionReply, DbSchemaRetentionRequest, DbSchemasReply,
    DeleteLedgerBody, SeedSystemSchemaReply, ShedOutcome,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::reply::{json_ok, map_host_err, render_typed, HostError};
use super::wire;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

fn to_val<T: Serialize>(value: T) -> Result<Value, HostError> {
    serde_json::to_value(value).map_err(|e| HostError::internal(e.to_string()))
}

pub(super) fn require_owner(ctx: &AccessContext, msg: &'static str) -> Result<(), HostError> {
    ctx.is_owner
        .then_some(())
        .ok_or_else(|| HostError::new(403, msg))
}

pub(super) fn require_empty_json_body(body: &[u8], msg: &'static str) -> Result<(), HostError> {
    if body.is_empty()
        || serde_json::from_slice::<serde_json::Map<String, Value>>(body)
            .is_ok_and(|f| f.is_empty())
    {
        Ok(())
    } else {
        Err(HostError::new(400, msg))
    }
}

pub(super) async fn admin_shed(ctx: &AccessContext, host: &Host) -> UdsResponse {
    let store = match host.records() {
        Ok(store) => store,
        Err(unavailable) => return render_typed::<AdminShedReply>(Err(unavailable.into()), ctx),
    };
    let rt = store.db_ops().native_runtime();
    let flush_err = rt.flush_native().await.err().map(|e| e.to_string());
    let (target_met, records_purged, purge_err) = match rt.purge_clean_memory(0) {
        Ok(r) => (flush_err.is_none() && r.target_met, r.records_purged, None),
        Err(e) => (false, 0, Some(e.to_string())),
    };
    json_ok(&AdminShedReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        shed: ShedOutcome {
            target_met,
            records_purged,
            error: flush_err.or(purge_err),
        },
    })
}

pub(super) async fn db_schemas(ctx: &AccessContext, host: &Host) -> UdsResponse {
    let res = async {
        let report = host
            .records()?
            .db_ops()
            .schema_storage_report()
            .await
            .map_err(|e| HostError::new(500, format!("db schemas failed: {e}")))?;
        Ok(DbSchemasReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            schema_storage: to_val(report)?,
        })
    }
    .await;
    render_typed(res, ctx)
}

pub(super) async fn db_cleanup(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let res = async {
        require_owner(ctx, "native cleanup is owner-only")?;
        let rt = host.records()?.db_ops().native_runtime();
        let cleanup = if req.method == "GET" {
            to_val(rt.status_cleanup())?
        } else {
            let b: DbCleanupRequest = if req.body.is_empty() {
                DbCleanupRequest::default()
            } else {
                serde_json::from_slice(&req.body)
                    .map_err(|e| HostError::new(400, format!("invalid cleanup request: {e}")))?
            };
            let request_id = b
                .request_id
                .as_deref()
                .map(uuid::Uuid::parse_str)
                .transpose()
                .map_err(|e| HostError::new(400, format!("invalid cleanup request: {e}")))?;
            to_val(
                rt.request_native_cleanup(request_id)
                    .await
                    .map_err(|e| map_host_err("native cleanup request failed", e.into()))?,
            )?
        };
        Ok(DbCleanupReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            cleanup,
        })
    }
    .await;
    render_typed(res, ctx)
}

pub(super) async fn db_flush(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let res = async {
        require_owner(ctx, "the local durability barrier is owner-only")?;
        require_empty_json_body(&req.body, "local flush body must be an empty object")?;
        let r = host
            .records()?
            .db_ops()
            .native_runtime()
            .flush_native()
            .await
            .map_err(|e| HostError::new(503, format!("local flush failed: {e}")))?;
        Ok(DbFlushReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            durable: true,
            native_flush: to_val(r)?,
        })
    }
    .await;
    render_typed(res, ctx)
}

pub(super) async fn db_native_status(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let res = async {
        require_owner(ctx, "the native status route is owner-only")?;
        let rt = host.records()?.db_ops().native_runtime();
        let mut storage_diagnostics = None;
        if std::env::var("LASTDB_SNAPSHOT_TIMING")
            .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "on"))
        {
            let inv = !req.body.is_empty()
                && serde_json::from_slice::<DbNativeStatusRequest>(&req.body)
                    .map_err(|_| HostError::new(400, "invalid native-status diagnostic options"))?
                    .inventory;
            if let Some(r) = rt
                .diagnostics_native(inv)
                .await
                .map_err(|e| map_host_err("storage diagnostic failed", e.into()))?
            {
                storage_diagnostics = Some(to_val(r)?);
            }
        }
        Ok(DbNativeStatusReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            native_disk: to_val(rt.status_native())?,
            storage_diagnostics,
        })
    }
    .await;
    render_typed(res, ctx)
}

pub(super) async fn db_delete_ledger(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let limit = wire::query_value(&req.target, "limit")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0) as usize;
    let res = async {
        let rows = host
            .records()?
            .db_ops()
            .records()
            .list_record_delete_ledger(limit)
            .await
            .map_err(|e| HostError::new(500, format!("delete-ledger failed: {e}")))?;
        let entries: Vec<Value> = rows.into_iter().map(to_val).collect::<Result<_, _>>()?;
        Ok(DbDeleteLedgerReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            delete_ledger: DeleteLedgerBody {
                count: entries.len(),
                entries,
            },
        })
    }
    .await;
    render_typed(res, ctx)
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
            409,
            format!(
                "clearing the operator policy of {}s puts the manifest TTL of {}s in force. existing_records_may_expire: every record older than {}s is deleted for good, a Range schema's at the next sweep.",
                op.ttl_seconds, res.ttl_seconds, res.ttl_seconds
            ),
        ));
    }
    Ok(true)
}

pub(super) async fn db_retention(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let res = async {
        require_owner(ctx, "schema retention is owner-only")?;
        let b: DbSchemaRetentionRequest = serde_json::from_slice(&req.body).map_err(|e| {
            HostError::new(400, format!("invalid /api/db/schema-retention body: {e}"))
        })?;
        if b.schema.is_empty() {
            return Err(HostError::new(400, "schema is required"));
        }
        let records = host.records()?;
        let store = records.db_ops().schemas();
        let ret_err = |e| HostError::new(400, format!("schema retention failed: {e}"));
        if b.action == "partitions" {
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
        let may_expire = if b.action == "clear" {
            check_clear_expiry(prev.as_ref(), b.confirm_expire_existing)?
        } else {
            false
        };
        let policy = if b.action == "get" {
            prev
        } else {
            match b.action.as_str() {
                "set" => store
                    .set_schema_retention_policy(
                        &b.schema,
                        SchemaRetentionPolicy::operator(
                            b.ttl_seconds.ok_or_else(|| {
                                HostError::new(400, "ttl_seconds is required for set")
                            })?,
                            b.hash_partitions,
                        ),
                    )
                    .await
                    .map_err(ret_err)?,
                "clear" => store
                    .clear_schema_retention_policy(&b.schema)
                    .await
                    .map_err(ret_err)?,
                _ => return Err(HostError::new(400, "action must be get, set, or clear")),
            }
            store
                .get_schema_retention_policy(&b.schema)
                .await
                .map_err(ret_err)?
        };
        let retention_policy = policy.map(to_val).transpose()?;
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
    .await;
    render_typed(res, ctx)
}

pub(super) async fn seed_system(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Req {
        schema: DeclarativeSchemaDefinition,
        #[serde(default)]
        isolated_copy: bool,
    }
    let res = async {
        if let Some(schema) = serde_json::from_slice::<Value>(&req.body)
            .ok()
            .as_ref()
            .and_then(|raw| raw.get("schema"))
        {
            schema_types::record_keys::refuse_named_keys(schema)
                .map_err(|e| HostError::new(400, e))?;
        }
        let r: Req = serde_json::from_slice(&req.body)
            .map_err(|e| HostError::new(400, format!("invalid system seed setup request: {e}")))?;
        if !r.isolated_copy || !fold_db::env_flag::var_truthy("LASTDB_ISOLATED_COPY") {
            return Err(HostError::new(
                409,
                "system seed setup requires isolated_copy=true and LASTDB_ISOLATED_COPY=1",
            ));
        }
        if r.schema
            .owner_app_id
            .as_deref()
            .is_some_and(|o| !o.trim().is_empty())
        {
            return Err(HostError::new(
                400,
                "system seed setup requires a schema without owner_app_id",
            ));
        }
        fold_db::schema::require_logical_layout(&r.schema.schema_type)
            .map_err(|e| HostError::new(400, e.to_string()))?;
        r.schema
            .validate()
            .map_err(|e| map_host_err("system seed setup failed", e.into()))?;
        let name = r.schema.name.clone();
        let records = host.records()?;
        let mgr = records.schema_manager();
        let _write_guard = mgr.lock_schema_writes().await;
        mgr.load_schema_internal(r.schema)
            .await
            .map_err(|e| map_host_err("system seed setup failed", e.into()))?;
        crate::log_sync::wake_loop(&host.active_database_id());
        Ok(SeedSystemSchemaReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            system_seed_schema: name,
            source: "system_seed".to_owned(),
        })
    }
    .await;
    render_typed(res, ctx)
}
