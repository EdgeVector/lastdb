//! The status of a write that waits, on any database of this node.

use super::app_api::mutation_id;
use super::*;

/// `POST /api/databases/{id}/write/status`: what became of a write that waits for a node
/// that may decide it, on any database of this node. `pending`: not decided, or the
/// decision has not arrived. `published` and `not_accepted` are final. `unknown`: this node
/// signed no pending write under that id (a write it applied itself does not wait, and has
/// no status).
pub(super) async fn write_status(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    selector: &str,
) -> UdsResponse {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StatusRequest {
        mutation_id: String,
    }
    if req.body.len() > 256 {
        return error_response(400, "invalid write status request", ctx);
    }
    let Ok(body) = serde_json::from_slice::<StatusRequest>(&req.body) else {
        return error_response(400, "invalid write status request", ctx);
    };
    let Some(id) = mutation_id(&body.mutation_id) else {
        return error_response(400, "invalid write status request", ctx);
    };
    let target = match super::app_api::target(Some(selector), host) {
        Ok(target) => target,
        Err(error) => return render(Err(error), ctx),
    };
    match crate::log_sync::write_status(host, &target.id, &id).await {
        Ok(status) => {
            json_ok(&json!({"ok": true, "mutation_id": body.mutation_id, "status": status}))
        }
        Err(_) => error_response(503, "write status is unavailable", ctx),
    }
}
