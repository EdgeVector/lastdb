//! Purpose header for staged snapshot uploads on hosted `/relay/v5/log/put`.

use std::sync::atomic::{AtomicBool, Ordering};

use relay_protocol::{snapshot_staging, ErrorCode};

use crate::log_sync::relay::CallError;

/// Env flag: when truthy, snapshot file/manifest `log/put` sends the purpose header.
const FLAG: &str = "LASTDB_SNAPSHOT_STAGING";

/// Cleared for the process after the relay answers `400 upload.purpose` (server flag off).
static SERVER_REJECTS_PURPOSE: AtomicBool = AtomicBool::new(false);

/// True when the client wants staged snapshot uploads and the relay has not refused the purpose.
pub(super) fn purpose_enabled() -> bool {
    fold_db::env_flag::var_truthy(FLAG) && !SERVER_REJECTS_PURPOSE.load(Ordering::Relaxed)
}

/// True when staging mark-retire / swap handling should run (same gate as the purpose header).
pub(in crate::log_sync) fn staging_enabled() -> bool {
    purpose_enabled()
}

/// Remember that this relay rejects the purpose header so later begins skip it.
pub(super) fn note_purpose_unsupported() {
    SERVER_REJECTS_PURPOSE.store(true, Ordering::Relaxed);
}

/// Hosted `log/put` header for a snapshot (file/manifest) upload when staging is on.
pub(super) fn for_snapshot_log_put() -> Option<(&'static str, &'static str)> {
    purpose_enabled().then_some(snapshot_staging::UPLOAD_PURPOSE_SNAPSHOT)
}

/// True when the relay refused the purpose header because staging is off there.
pub(super) fn is_purpose_refusal(error: &CallError) -> bool {
    error.refusal(400).is_some_and(|answer| {
        answer.code == ErrorCode::InvalidRequest && answer.field == "upload.purpose"
    })
}

/// True when the relay has no mark-retire route (server flag off).
pub(in crate::log_sync) fn is_mark_route_missing(error: &CallError) -> bool {
    error
        .refusal(404)
        .is_some_and(|answer| answer.code == ErrorCode::NotFound && answer.field == "http.route")
}

/// True when a second stage is blocked (open/promoted session, including retire grace).
pub(in crate::log_sync) fn is_staging_conflict(error: &CallError) -> bool {
    error.refusal(409).is_some_and(|answer| {
        answer.code == ErrorCode::Conflict && answer.field == "snapshot.staging"
    })
}

/// True when live or staged quota refused the request.
pub(in crate::log_sync) fn is_quota_bytes(error: &CallError) -> bool {
    error.refusal(429).is_some_and(|answer| {
        answer.code == ErrorCode::RateLimited && answer.field == "quota.bytes"
    })
}
