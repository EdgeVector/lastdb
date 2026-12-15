//! `POST /api/v1/db/alternate-index`: check or rebuild the alternate-key index of a store.

use fold_db::access::AccessContext;
use lastdb_api::{
    AlternateIndexBody, DbAlternateIndexAction, DbAlternateIndexReply, DbAlternateIndexRequest,
    Error,
};

use super::admin_routes::require_owner;
use super::reply::{map_host_err, HostError};
use super::store_contract;
use crate::host::Host;

/// `POST /api/v1/db/alternate-index {"action": "check" | "rebuild", "schema": "<name>"}`
/// compares the alternate-key index rows of a schema with its records, or makes
/// them match. Without `schema` it does every schema that declares alternate keys.
/// The rows are derived from the records, so a rebuild changes no record, signs
/// nothing for the spool, and is safe to run again. `work` in the reply lists
/// the keys the store is filling or removing after a schema update.
pub(super) async fn db_alternate_index(
    request: DbAlternateIndexRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DbAlternateIndexReply, Error> {
    require_owner(
        ctx,
        "the alternate-key index check and rebuild are owner-only",
    )?;
    if request.action == DbAlternateIndexAction::Unknown {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "action is not check or rebuild",
        )
        .into());
    }
    let rebuild = request.action == DbAlternateIndexAction::Rebuild;
    let records = host.records().map_err(HostError::from)?;
    let schemas = records.schema_manager();
    let names = match request.schema {
        Some(name) if name.is_empty() => {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "schema must not be empty",
            )
            .into());
        }
        Some(name) => vec![
            super::schema_routes::resolve_schema_name(host, &name)?.ok_or_else(|| {
                HostError::new(
                    lastdb_api::ErrorCode::NotFound,
                    format!("Schema '{name}' not found"),
                )
            })?,
        ],
        None => schemas
            .schemas_with_alternate_keys()
            .map_err(|e| map_host_err("alternate-key index failed", e.into()))?,
    };
    let mut reports = Vec::with_capacity(names.len());
    for name in &names {
        let report = schemas
            .alternate_index(name, rebuild)
            .await
            .map_err(|e| map_host_err("alternate-key index failed", e.into()))?;
        reports.push(store_contract::alternate_index_schema(report));
    }
    // The keys the store is still filling or removing (`key_fill`). A
    // check during a fill reports the rows the fill has not written yet.
    let work = records
        .alternate_key_work()
        .await
        .map_err(|e| map_host_err("alternate-key index failed", e.into()))?;
    Ok(DbAlternateIndexReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        alternate_index: AlternateIndexBody {
            action: request.action,
            schemas: reports,
            work: work
                .into_iter()
                .map(store_contract::alternate_index_work)
                .collect(),
        },
    })
}
