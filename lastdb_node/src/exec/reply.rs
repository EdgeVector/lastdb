//! Replies of both sockets: a contract reply type on success, the one `ErrorEnvelope` on every
//! refusal, and the node's internal error (`HostError`) that handlers build before it becomes a
//! contract `Error`. The conversions from store errors are in `store_errors`.

use fold_db::fold_db_core::query::fill_wait::FILLING;
use lastdb_api::error::{DetailBirthPending, DetailUpgrading};
use lastdb_api::{
    Error, ErrorCode, ErrorDetail, ErrorDetailBirthPending, ErrorDetailUpgrading, ErrorEnvelope,
    ErrorReason,
};
use serde::Serialize;

use crate::lastdb_uds::uds_http::UdsResponse;

pub(in crate::exec) use super::store_errors::map_host_err;
pub(in crate::exec) use crate::lastdb_uds::uds_http::reason_phrase as status_reason;

/// A 200 reply with a JSON body.
pub(in crate::exec) fn json_ok<T: Serialize + ?Sized>(body: &T) -> UdsResponse {
    serde_json::to_vec(body).map_or_else(
        |_| error_reply(Error::new(ErrorCode::Internal, "reply did not encode")),
        |bytes| UdsResponse::new(200, "OK", bytes).with_header("Content-Type", "application/json"),
    )
}

/// The reply of a handler of route `R`: its contract reply type, or its refusal.
pub(in crate::exec) fn reply<R: lastdb_api::Route>(result: Result<R::Reply, Error>) -> UdsResponse
where
    R::Reply: Serialize,
{
    match result {
        Ok(body) => json_ok(&body),
        Err(error) => error_reply(error),
    }
}

/// A refusal at the status of its code, with the `Retry-After` its code names. Status 500
/// hides the cause: the message is `internal error`, and index, reason and detail are omitted.
pub(in crate::exec) fn error_reply(error: Error) -> UdsResponse {
    let retry = error.code.retry_after_secs();
    error_reply_with_retry(error, retry)
}

/// [`error_reply`] with an explicit `Retry-After`.
pub(in crate::exec) fn error_reply_with_retry(mut error: Error, retry: Option<u64>) -> UdsResponse {
    let status = error.code.http_status();
    if status == 507 {
        tracing::warn!(target: "lastdb_node::exec", status, "handler storage full: {}", error.message);
    } else if status == 500 {
        tracing::error!(target: "lastdb_node::exec", status, "handler error: {}", error.message);
        error.message = "internal error".to_owned();
        error.index = None;
        error.reason = None;
        error.detail = None;
    }
    let body = serde_json::to_vec(&ErrorEnvelope::from(error)).unwrap_or_else(|_| {
        br#"{"error":{"code":"internal","message":"internal error"}}"#.to_vec()
    });
    let response = UdsResponse::new(status, status_reason(status), body)
        .with_header("Content-Type", "application/json");
    match retry {
        Some(seconds) => response.with_header(
            lastdb_api::limits::headers::RETRY_AFTER,
            seconds.to_string(),
        ),
        None => response,
    }
}

/// The node's internal error. Handlers build it with a contract [`ErrorCode`]; its HTTP status
/// and default `Retry-After` come from the code. It becomes a contract [`Error`] through
/// [`super::app_api::error_envelope`], the one conversion both sockets use.
#[derive(Debug, Clone)]
pub(in crate::exec) struct HostError {
    pub(in crate::exec) code: ErrorCode,
    pub(in crate::exec) message: String,
    /// Set when an app API refusal concerns one mutation in the list.
    pub(in crate::exec) index: Option<usize>,
    /// Why a write condition did not hold.
    pub(in crate::exec) reason: Option<ErrorReason>,
    /// A longer `Retry-After` than the code's default (a rate limit names its own wait).
    retry_after: Option<u64>,
    /// The typed detail of the refusal. Boxed so the error stays small in a `Result`.
    pub(in crate::exec) detail: Option<Box<ErrorDetail>>,
}

impl HostError {
    pub(in crate::exec) fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            index: None,
            reason: None,
            retry_after: None,
            detail: None,
        }
    }

    /// The HTTP status of this refusal, from its code.
    pub(in crate::exec) const fn status(&self) -> u16 {
        self.code.http_status()
    }

    /// Seconds for `Retry-After`: the refusal's own wait, else its code's default.
    pub(in crate::exec) fn retry_after_secs(&self) -> Option<u64> {
        self.retry_after.or_else(|| self.code.retry_after_secs())
    }

    /// The refusal of a write while a prepare-stop hold is set.
    pub(in crate::exec) fn upgrading() -> Self {
        Self::new(ErrorCode::Upgrading, "the node is upgrading; retry").with_detail(
            ErrorDetail::Upgrading(ErrorDetailUpgrading {
                error: DetailUpgrading,
                retry_after_ms: crate::prepare_stop::RETRY_AFTER_MS,
            }),
        )
    }

    /// Refuse a local write to the database `database_id` while it waits for a newer LastDB:
    /// it holds a change of its owner that this build does not understand. Every route that
    /// writes asks here before it stages anything. The same write succeeds after the upgrade.
    pub(in crate::exec) async fn refuse_paused(
        host: &crate::host::Host,
        database_id: &str,
    ) -> Result<(), Self> {
        match crate::log_sync::write_refusal(host, database_id)
            .await
            .map_err(Self::internal)?
        {
            Some(unknown) => Err(Self::new(
                ErrorCode::NeedsUpgrade,
                crate::database_author::paused_refusal(&unknown),
            )),
            None => Ok(()),
        }
    }

    /// The refusal of a write to a shared database this device joined by id
    /// before its birth arrived from the relay. The sync loop pulls the birth;
    /// the same write succeeds after it.
    pub(in crate::exec) fn birth_pending() -> Self {
        let message = "this database has no signed birth on this node yet; retry after sync";
        Self::new(ErrorCode::BirthPending, message).with_detail(ErrorDetail::BirthPending(
            ErrorDetailBirthPending {
                error: DetailBirthPending,
                message: message.to_owned(),
                retry_after_ms: lastdb_api::limits::BIRTH_PENDING_RETRY_SECS * 1000,
            },
        ))
    }

    /// The refusal of a read through an alternate key that is still being
    /// filled once the node's wait is over. The same read answers when the fill ends.
    pub(in crate::exec) fn key_filling() -> Self {
        Self::new(ErrorCode::KeyFilling, FILLING)
    }

    /// The refusal for a schema name that no schema on this node has.
    pub(in crate::exec) fn schema_absent(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::SchemaAbsent, message)
    }

    pub(in crate::exec) fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    /// The mutation this refusal concerns.
    pub(in crate::exec) fn at(mut self, index: usize) -> Self {
        self.index = Some(index);
        self
    }

    /// Why a write condition did not hold.
    pub(in crate::exec) fn with_reason(mut self, reason: ErrorReason) -> Self {
        self.reason = Some(reason);
        self
    }

    /// Ask the caller to wait `seconds` before a retry, longer than the code's default.
    pub(in crate::exec) fn with_retry_after(mut self, seconds: u64) -> Self {
        self.retry_after = Some(seconds);
        self
    }

    /// The typed detail of the refusal.
    pub(in crate::exec) fn with_detail(mut self, detail: ErrorDetail) -> Self {
        self.detail = Some(Box::new(detail));
        self
    }
}

impl From<HostError> for Error {
    fn from(error: HostError) -> Self {
        if error.code == ErrorCode::Internal {
            tracing::error!(target: "lastdb_node::exec", "handler error: {}", error.message);
        }
        super::app_api::error_envelope(&error).error
    }
}
