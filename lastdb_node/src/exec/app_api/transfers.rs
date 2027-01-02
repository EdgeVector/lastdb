//! `POST /app/v6/transfers`: active attached-file transfer counters.

use lastdb_api::route::TransfersProgressRoute;
use lastdb_api::TransfersProgressRequest;
use relay_protocol::is_hex64;

use super::{bad, fail, ok, refused_body};
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::log_sync::transfer_progress;

/// `POST /app/v6/transfers`.
pub(in crate::exec) fn transfers_progress(req: &UdsRequest) -> UdsResponse {
    let request: TransfersProgressRequest = match serde_json::from_slice(&req.body) {
        Ok(request) => request,
        Err(error) => return fail(&refused_body(error.to_string())),
    };
    if let Some(sha) = request.sha.as_deref() {
        if !is_hex64(sha) {
            return fail(&bad("sha must be 64 lowercase hex characters"));
        }
    }
    ok::<TransfersProgressRoute>(transfer_progress::reply(request.sha.as_deref()))
}
