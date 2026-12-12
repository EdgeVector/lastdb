//! The wall-clock budget of each route, and the timeout that turns a handler past its budget
//! into a `busy` refusal.

use std::future::Future;
use std::time::Duration;

use fold_db::access::AccessContext;
use lastdb_api::route::*;
use lastdb_api::{Error, ErrorCode};

use super::reply::error_reply;
use crate::lastdb_uds::uds_http::UdsResponse;
use crate::lastdb_uds::uds_router::Matched;
use crate::lastdb_uds::{admin_handler_timeout, handler_timeout};

/// Run `fut` within `budget`. Past it the reply is a `busy` refusal.
pub(in crate::exec) async fn with_handler_timeout_budget<F: Future<Output = UdsResponse>>(
    ctx: &AccessContext,
    budget: Duration,
    fut: F,
) -> UdsResponse {
    tokio::time::timeout(budget, fut)
        .await
        .unwrap_or_else(|_| error_reply(deadline_exceeded(ctx, budget)))
}

/// Run a handler within `budget`. Past it the result is a `busy` refusal.
pub(in crate::exec) async fn within_budget<T>(
    ctx: &AccessContext,
    budget: Duration,
    fut: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::time::timeout(budget, fut)
        .await
        .unwrap_or_else(|_| Err(deadline_exceeded(ctx, budget)))
}

fn deadline_exceeded(ctx: &AccessContext, budget: Duration) -> Error {
    tracing::warn!(
        caller = %ctx.user_id,
        timeout_secs = budget.as_secs(),
        "uds handler deadline exceeded; returning 503"
    );
    Error::new(
        ErrorCode::Busy,
        "node is busy: handler deadline exceeded; retry after 1s",
    )
}

/// The wall-clock budget of one route.
#[must_use]
pub(in crate::exec) fn route_budget(matched: &Matched) -> Duration {
    let admin = matched.is::<DbSchemasRoute>()
        || matched.is::<DatabaseDbSchemasRoute>()
        || matched.is::<DbDeleteLedgerRoute>()
        || matched.is::<DatabaseDbDeleteLedgerRoute>()
        || matched.is::<DbAlternateIndexRoute>()
        || matched.is::<DatabaseDbAlternateIndexRoute>()
        || matched.is::<AppsDeclareSchemaRoute>()
        || matched.is::<DatabaseAppsDeclareSchemaRoute>()
        || matched.is::<DropSchemaRoute>()
        || matched.is::<DatabaseDropSchemaRoute>()
        || matched.is::<BackupSnapshotStatusRoute>()
        || matched.is::<BackupSnapshotRequestRoute>()
        || matched.is::<CloudWakeRoute>();
    if admin {
        admin_handler_timeout()
    } else if matched.is::<StatusRoute>() || matched.is::<OpsRoute>() {
        Duration::from_secs(2)
    } else if matched.is::<AdminShedRoute>() || matched.is::<DatabaseAdminShedRoute>() {
        Duration::from_secs(60)
    } else if matched.is::<SystemBootIdentityRoute>() {
        Duration::from_secs(1)
    } else if matched.is::<SystemPrepareStopRoute>() {
        // The handler applies its own deadline (`deadline_ms`, at most `MAX_DEADLINE_MS`);
        // this budget only keeps the reply an error envelope.
        Duration::from_millis(crate::prepare_stop::MAX_DEADLINE_MS)
            .saturating_add(admin_handler_timeout())
    } else if matched.is::<DatabasesRoute>() || matched.is::<MailboxRoute>() {
        // The handler applies the real deadline. This budget only keeps the reply an
        // error envelope.
        admin_handler_timeout().saturating_add(handler_timeout())
    } else {
        handler_timeout()
    }
}
