//! Received signed-log route handlers.
//!
//! Read a received database, sign a proposal where this node may propose, and read
//! that proposal's status.

use super::app_api::mutation_id;
use super::*;
use crate::log_sync::WritePath;
use crate::registered_share::RegisteredShare;

/// `POST /api/databases/{id}/submissions`: sign a proposal. The node asks what its key may
/// do in the database, as the write call does. Where it may propose, it signs the proposal.
/// Where it may write directly, the route does not write a record.
pub(super) async fn submit_signed(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    selector: &str,
) -> UdsResponse {
    let Some(id) = req.header("Idempotency-Key").and_then(mutation_id) else {
        return error_response(400, "a shared write requires a UUID Idempotency-Key", ctx);
    };
    if let Err(error) = super::app_api::require_change_grant(&req.body) {
        return render(Err(error), ctx);
    }
    match super::app_api::write_path(host, Some(selector)).await {
        Ok((target, WritePath::Propose)) => {
            match super::app_api::propose_document(host, &target, &id, &req.body).await {
                Ok(pending) => pending.accepted("submitted", true),
                Err(error) => render(Err(error), ctx),
            }
        }
        Ok((_, WritePath::Direct)) => error_response(404, NO_SUBMISSIONS, ctx),
        Ok((_, WritePath::Neither)) => render(Err(super::app_api::may_not_propose()), ctx),
        Err(error) => render(Err(error), ctx),
    }
}

/// What the proposal calls answer for a database where this node writes directly.
pub(super) const NO_SUBMISSIONS: &str = "this database has no received submissions";

/// `POST /api/databases/{id}/change`: one change to one record, from the proposal
/// document. The node asks what its key may do in the database, as the write call does.
/// Where it may write directly, the change is applied and the answer is `applied`. Where it
/// may only propose, the change is queued as a proposal and the answer is `pending`.
pub(super) async fn change_record(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    selector: &str,
) -> UdsResponse {
    let Some(id) = req.header("Idempotency-Key").and_then(mutation_id) else {
        return error_response(400, "a change requires a UUID Idempotency-Key", ctx);
    };
    if let Err(error) = super::app_api::require_change_grant(&req.body) {
        return render(Err(error), ctx);
    }
    match super::app_api::write_path(host, Some(selector)).await {
        Ok((target, WritePath::Propose)) => {
            match super::app_api::propose_document(host, &target, &id, &req.body).await {
                Ok(pending) => pending.accepted("pending", true),
                Err(error) => render(Err(error), ctx),
            }
        }
        Ok((_, WritePath::Direct)) => match apply(host, selector, &req.body).await {
            Ok(()) => json_ok(&json!({
                "ok": true, "status": "applied", "mutation_id": id.to_string(),
            })),
            Err(error) => render(Err(error), ctx),
        },
        Ok((_, WritePath::Neither)) => render(Err(super::app_api::may_not_propose()), ctx),
        Err(error) => render(Err(error), ctx),
    }
}

async fn apply(host: &Host, selector: &str, body: &[u8]) -> Result<(), HostError> {
    let change = super::app_api::parse_change(body, selector)?;
    super::app_api::apply_change(host, change).await
}

pub(super) async fn read_signed(
    route: DataRoute,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    share: &RegisteredShare,
) -> UdsResponse {
    let store = match host.databases.find(share.id.as_str()) {
        Some(Ok(database)) => std::sync::Arc::clone(&database.store),
        Some(Err(unavailable)) => return render(Err(unavailable.into()), ctx),
        None => return error_response(503, "database store is unavailable", ctx),
    };
    crate::log_sync::note_receiver(share.id.as_str(), &store);
    host.with_records(
        store,
        super::execute_data_route_with_timeout(route, req, ctx, host),
    )
    .await
}

pub(super) async fn submission_status(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    share: &RegisteredShare,
) -> UdsResponse {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct StatusRequest {
        mutation_id: String,
    }
    if req.body.len() > 256 {
        return error_response(400, "invalid submission status request", ctx);
    }
    let Ok(body) = serde_json::from_slice::<StatusRequest>(&req.body) else {
        return error_response(400, "invalid submission status request", ctx);
    };
    let Some(id) = mutation_id(&body.mutation_id) else {
        return error_response(400, "invalid submission status request", ctx);
    };
    match crate::log_sync::share_write_status(host, share.id.as_str(), &id).await {
        Ok(status) => {
            json_ok(&json!({"ok": true, "mutation_id": body.mutation_id, "status": status}))
        }
        Err(_) => error_response(503, "submission status is unavailable", ctx),
    }
}
