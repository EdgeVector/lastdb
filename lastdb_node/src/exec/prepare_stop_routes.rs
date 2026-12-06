//! `POST /api/system/prepare-stop` and its cancel: the write hold and the upload before a stop.

use fold_db::access::AccessContext;
use lastdb_api::{PrepareStopCancelReply, PrepareStopReply, PrepareStopRequest};

use super::admin_routes::{require_empty_json_body, require_owner};
use super::reply::{json_ok, render, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

/// The state a prepare-stop answer reports: the spool head and the acknowledged position of the
/// default database, whether every open database is caught up with the cloud, and the spool of
/// every database.
fn prepare_stop_state(host: &Host, detail: &str) -> UdsResponse {
    // A default database that is not open accepts no write: its spool holds nothing to send.
    let (head, acked, unavailable) = match host.default_store() {
        Ok(store) => {
            let status = store.db_ops().native_runtime().accepted_status();
            (status.head, status.acked, None)
        }
        Err(unavailable) => (0, 0, Some(unavailable.to_string())),
    };
    let all_drained = host.databases.all().iter().all(|database| {
        let status = database.store.db_ops().native_runtime().accepted_status();
        status.acked >= status.head
    });
    let cloud = if crate::cloud::relay_base_url(&host.home).is_none() {
        "off"
    } else if acked >= head && all_drained {
        "current"
    } else {
        "behind"
    };
    // `head` and `acked` are of the default database; `cloud` reflects every open database.
    json_ok(&PrepareStopReply {
        head,
        acked,
        cloud: cloud.to_owned(),
        detail: detail.to_owned(),
        unavailable,
        databases: host.database_rows(),
    })
}

/// `POST /api/system/prepare-stop`: refuse new writes, then send the spool to the cloud.
pub(super) async fn prepare_stop(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    use std::time::{Duration, Instant};

    use crate::prepare_stop as hold;

    let parsed: Result<PrepareStopRequest, HostError> = (|| {
        require_owner(ctx, "prepare-stop is owner-only")?;
        let request: PrepareStopRequest = if req.body.is_empty() {
            PrepareStopRequest::default()
        } else {
            serde_json::from_slice(&req.body).map_err(|e| {
                HostError::new(
                    400,
                    format!(
                        "invalid /api/system/prepare-stop body: expected {{upload, deadline_ms, hold_ms}}: {e}"
                    ),
                )
            })?
        };
        if request.hold_ms == 0 || request.hold_ms > hold::MAX_HOLD_MS {
            return Err(HostError::new(
                400,
                format!("hold_ms must be from 1 to {}", hold::MAX_HOLD_MS),
            ));
        }
        if request.deadline_ms > hold::MAX_DEADLINE_MS {
            return Err(HostError::new(
                400,
                format!("deadline_ms must be at most {}", hold::MAX_DEADLINE_MS),
            ));
        }
        Ok(request)
    })();
    let request = match parsed {
        Ok(request) => request,
        Err(error) => return render(Err(error), ctx),
    };
    let began = Instant::now();
    let deadline = Duration::from_millis(request.deadline_ms);
    let Some(drain_lock) = hold::lock_drain(deadline).await else {
        return render(
            Err(
                HostError::new(503, "another prepare-stop drain is already in progress")
                    .with_retry_after(1),
            ),
            ctx,
        );
    };
    let drain_guard = match hold::begin(
        drain_lock,
        Duration::from_millis(request.hold_ms),
        request.upload,
    ) {
        hold::Begin::AlreadyDrained { detail } => return prepare_stop_state(host, &detail),
        hold::Begin::Drain(guard) => guard,
    };
    tracing::info!(
        target: "lastdbd::prepare_stop",
        generation = drain_guard.generation(),
        refreshed = drain_guard.refreshed(),
        upload = request.upload,
        deadline_ms = request.deadline_ms,
        hold_ms = request.hold_ms,
        "prepare-stop: new writes are refused"
    );
    let in_flight = hold::wait_idle(deadline.saturating_sub(began.elapsed())).await;
    let (detail, uploaded) = if in_flight > 0 {
        (
            format!("{in_flight} writes were still running when the deadline passed"),
            false,
        )
    } else if request.upload {
        upload_spool(host, deadline.saturating_sub(began.elapsed())).await
    } else {
        ("upload was not asked for".to_owned(), false)
    };
    drain_guard.finish(&detail, uploaded);
    prepare_stop_state(host, &detail)
}

/// The most sends of the spool in one drain.
const UPLOAD_TRIES: u32 = 4;
/// The wait after the first failed send, doubled after each one after it.
const UPLOAD_RETRY_BASE: std::time::Duration = std::time::Duration::from_secs(2);

fn has_http_status(error: &str, codes: &[u16]) -> bool {
    let mut rest = error;
    while let Some((_, after)) = rest.split_once("HTTP ") {
        let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
        if digits.len() == 3
            && digits
                .parse::<u16>()
                .is_ok_and(|code| codes.contains(&code))
        {
            return true;
        }
        rest = after;
    }
    false
}

/// Permanent errors that cannot recover by retrying `send_spool` while writes
/// remain blocked.
fn is_permanent_upload_error(error: &str) -> bool {
    error.contains("local capture is off")
        || error.contains("the first snapshot is not named yet")
        || error.contains("snapshot_required")
        || error.contains("cloud sync is not connected")
        || error.contains("holds writes from before it signed them")
        || has_http_status(error, &[401, 402, 403, 426])
}

/// Send the spool within `left`, and send it again after a failure while tries and time
/// remain. One failed upload, such as a store 500 that outlasts the relay client's own short
/// retries, would otherwise leave the cloud behind and refuse the upgrade. A send that did not
/// finish leaves the relay where it was, so the next send starts from what the relay acked.
/// Permanent errors short-circuit immediately instead of burning retries while holding writes.
async fn upload_spool(host: &Host, left: std::time::Duration) -> (String, bool) {
    use std::time::Instant;

    let end = Instant::now() + left;
    let mut wait = UPLOAD_RETRY_BASE;
    for tried in 1..=UPLOAD_TRIES {
        let left = end.saturating_duration_since(Instant::now());
        let error = match tokio::time::timeout(left, crate::log_sync::send_spool(host)).await {
            Ok(Ok(())) => return ("uploaded the spool".to_owned(), true),
            Ok(Err(error)) => error,
            Err(_) => {
                return (
                    "the deadline passed before the upload finished".to_owned(),
                    false,
                );
            }
        };
        // With no relay or a permanent refusal the send fails the same way every time.
        let final_try = tried == UPLOAD_TRIES
            || crate::cloud::relay_base_url(&host.home).is_none()
            || is_permanent_upload_error(&error);
        if final_try || end.saturating_duration_since(Instant::now()) <= wait {
            return (error, false);
        }
        tracing::warn!(
            target: "lastdbd::prepare_stop",
            tried,
            retry_after_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            %error,
            "prepare-stop: the spool upload failed; sending it again"
        );
        tokio::time::sleep(wait).await;
        wait *= 2;
    }
    ("the spool upload was not tried".to_owned(), false)
}

/// `POST /api/system/prepare-stop/cancel`: accept writes again.
pub(super) fn prepare_stop_cancel(req: &UdsRequest, ctx: &AccessContext) -> UdsResponse {
    let res: Result<(), HostError> = (|| {
        require_owner(ctx, "prepare-stop is owner-only")?;
        require_empty_json_body(
            &req.body,
            "invalid /api/system/prepare-stop/cancel body: expected an empty JSON object",
        )?;
        Ok(())
    })();
    if let Err(error) = res {
        return render(Err(error), ctx);
    }
    match crate::prepare_stop::cancel() {
        crate::prepare_stop::CancelResult::Cancelled { was_holding } => {
            tracing::info!(
                target: "lastdbd::prepare_stop",
                was_holding,
                "prepare-stop cancelled"
            );
            json_ok(&PrepareStopCancelReply {
                holding: false,
                was_holding,
            })
        }
        crate::prepare_stop::CancelResult::DrainInProgress => {
            tracing::warn!(
                target: "lastdbd::prepare_stop",
                "prepare-stop cancel refused: drain in progress"
            );
            render(
                Err(HostError::new(
                    409,
                    "a prepare-stop drain is currently in progress",
                )),
                ctx,
            )
        }
    }
}
