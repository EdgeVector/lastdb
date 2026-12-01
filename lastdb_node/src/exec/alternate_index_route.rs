//! `POST /api/db/alternate-index`: check or rebuild the alternate-key index of a store.

use fold_db::access::AccessContext;
use serde::Deserialize;
use serde_json::json;

use super::admin_routes::require_owner;
use super::reply::{map_host_err, render, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

/// `POST /api/db/alternate-index {"action": "check" | "rebuild", "schema": "<name>"}`
/// compares the alternate-key index rows of a schema with its records, or makes
/// them match. Without `schema` it does every schema that declares alternate keys.
/// The rows are derived from the records, so a rebuild changes no record, signs
/// nothing for the spool, and is safe to run again. `work` in the reply lists
/// the keys the store is filling or removing after a schema update.
pub(super) async fn db_alternate_index(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Body {
        action: String,
        #[serde(default)]
        schema: Option<String>,
    }
    let res = async {
        require_owner(
            ctx,
            "the alternate-key index check and rebuild are owner-only",
        )?;
        let b: Body = serde_json::from_slice(&req.body).map_err(|e| {
            HostError::new(400, format!("invalid /api/db/alternate-index body: {e}"))
        })?;
        let rebuild = match b.action.as_str() {
            "check" => false,
            "rebuild" => true,
            _ => return Err(HostError::new(400, "action must be check or rebuild")),
        };
        let schemas = host.records()?.schema_manager();
        let names = match b.schema {
            Some(name) if name.is_empty() => {
                return Err(HostError::new(400, "schema must not be empty"));
            }
            Some(name) => vec![super::schema_routes::resolve_schema_name(host, &name)?
                .ok_or_else(|| HostError::new(404, format!("Schema '{name}' not found")))?],
            None => schemas
                .schemas_with_alternate_keys()
                .map_err(|e| map_host_err("alternate-key index failed", e.into()))?,
        };
        let mut reports = Vec::with_capacity(names.len());
        for name in &names {
            reports.push(
                schemas
                    .alternate_index(name, rebuild)
                    .await
                    .map_err(|e| map_host_err("alternate-key index failed", e.into()))?,
            );
        }
        // The keys the store is still filling or removing (`key_fill`). A
        // check during a fill reports the rows the fill has not written yet.
        let work = host
            .records()?
            .alternate_key_work()
            .await
            .map_err(|e| map_host_err("alternate-key index failed", e.into()))?;
        Ok(json!({ "alternate_index": { "action": b.action, "schemas": reports, "work": work } }))
    }
    .await;
    render(res, ctx)
}
