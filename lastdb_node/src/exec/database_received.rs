//! Received signed-log route handlers.
//!
//! Read a received database, append a proposal, and read that proposal's status.

use super::*;
use crate::registered_share::RegisteredShare;

pub(super) async fn submit_signed(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    share: &RegisteredShare,
) -> UdsResponse {
    let Some(id) = req.header("Idempotency-Key").and_then(mutation_id) else {
        return error_response(400, "a shared write requires a UUID Idempotency-Key", ctx);
    };
    if let Err(error) = super::app_api::require_change_grant(&req.body) {
        return render(Err(error), ctx);
    }
    // The role the owner's grants give this node decides, and nothing beside it.
    match crate::log_sync::submit_share_write(host, share, &id, &req.body).await {
        Ok(sequence) => accepted("submitted", &id, sequence),
        Err(error) => contribution_failure(&error, ctx),
    }
}

/// The 202 answer of a proposal that the log accepted.
fn accepted(status: &str, id: &uuid::Uuid, sequence: u64) -> UdsResponse {
    let mut response = json_ok(&json!({
        "ok": true, "status": status, "mutation_id": id.to_string(),
        "submission_sequence": sequence,
    }));
    if response.status == 200 {
        response.status = 202;
        response.reason = "Accepted";
    }
    response
}

fn contribution_failure(
    error: &crate::log_sync::ContributionError,
    ctx: &AccessContext,
) -> UdsResponse {
    use crate::log_sync::ContributionError;
    match error {
        ContributionError::Unavailable => render(
            Err(HostError::new(503, error.to_string())
                .with_retry_after(super::database_share::RETRY_AFTER_SECS)),
            ctx,
        ),
        ContributionError::Forbidden => error_response(403, &error.to_string(), ctx),
        ContributionError::Invalid => error_response(400, &error.to_string(), ctx),
        ContributionError::Conflict => error_response(409, &error.to_string(), ctx),
        ContributionError::NotCreator => rule_refusal(403, NOT_RECORD_CREATOR, error, ctx),
        ContributionError::ExpectedState => rule_refusal(409, EXPECTED_STATE_MISMATCH, error, ctx),
    }
}

/// The member's device ran the owner's record rule on its own proposal and
/// refused it. Nothing was signed, so nothing waits and nothing is sent.
const NOT_RECORD_CREATOR: &str = "not_record_creator";
const EXPECTED_STATE_MISMATCH: &str = "expected_state_mismatch";

fn rule_refusal(
    status: u16,
    code: &'static str,
    error: &crate::log_sync::ContributionError,
    ctx: &AccessContext,
) -> UdsResponse {
    let message = error.to_string();
    let body = json!({ "error": code, "message": message });
    render(
        Err(HostError::structured(status, message, body).with_code(code)),
        ctx,
    )
}

/// `POST /api/databases/{id}/change`: one change to one record, from the
/// proposal document. An owned or the personal database (`share` is `None`)
/// applies it and answers `applied`. A received database is changed only by a
/// proposal: the change is queued and the answer is `pending`. Only the
/// publisher signs changes that count. Whether this node may propose is the
/// role the owner's grants give it, and nothing beside the grant.
pub(super) async fn change_record(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    selector: &str,
    share: Option<&RegisteredShare>,
) -> UdsResponse {
    let Some(id) = req.header("Idempotency-Key").and_then(mutation_id) else {
        return error_response(400, "a change requires a UUID Idempotency-Key", ctx);
    };
    if let Err(error) = super::app_api::require_change_grant(&req.body) {
        return render(Err(error), ctx);
    }
    match share {
        Some(share) => match crate::log_sync::submit_share_write(host, share, &id, &req.body).await
        {
            Ok(sequence) => accepted("pending", &id, sequence),
            Err(error) => contribution_failure(&error, ctx),
        },
        None => match apply(host, selector, &req.body).await {
            Ok(()) => json_ok(&json!({
                "ok": true, "status": "applied", "mutation_id": id.to_string(),
            })),
            Err(error) => render(Err(error), ctx),
        },
    }
}

async fn apply(host: &Host, selector: &str, body: &[u8]) -> Result<(), HostError> {
    let change = super::app_api::parse_change(body, selector)?;
    super::app_api::apply_change(host, change).await
}

/// A non-nil lowercase hyphenated UUID, the proposal id.
fn mutation_id(text: &str) -> Option<uuid::Uuid> {
    let id = uuid::Uuid::parse_str(text).ok()?;
    (!id.is_nil() && id.to_string() == text).then_some(id)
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
    match crate::log_sync::share_write_status(host, share, &id).await {
        Ok(status) => {
            json_ok(&json!({"ok": true, "mutation_id": body.mutation_id, "status": status}))
        }
        Err(_) => error_response(503, "submission status is unavailable", ctx),
    }
}
