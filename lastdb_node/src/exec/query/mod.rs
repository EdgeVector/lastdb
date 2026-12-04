//! Keyed and alternate reads used by the app API.

use std::sync::Arc;

use fold_db::schema::types::field::KeyWindow;
use fold_db::schema::types::key_comparison::KeyComparisonContext;
use fold_db::schema::types::{KeyValue, Query, QueryCursor};
use serde_json::Value;

use super::reply::HostError;
use super::schema_routes::resolve_schema_name;
use super::wire::QueryRequest;
use crate::host::Host;

mod format;

use format::{
    cursor_payload, format_alternate_keys, format_alternate_page, format_rows, key_rows, sort_rows,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::exec) enum QueryResponseFormat {
    #[default]
    Full,
    Values,
    /// Each row holds only its `key` (and `matched_key` through an alternate).
    /// The records are still read and checked; their fields are not copied.
    Keys,
}

/// Read views one request tries while fills of alternate keys begin and end.
const FILL_TRIES: usize = 3;

fn clamp_request_limit(limit: Option<usize>) -> usize {
    limit.unwrap_or(100).min(1000)
}

pub(in crate::exec) async fn execute_query_with<T, F, Fut>(
    host: &Host,
    req: QueryRequest,
    mut after: F,
) -> Result<T, HostError>
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<T, HostError>>,
{
    if req.query.key_name.is_none() {
        return execute_in_view(host, req, None, &mut after)
            .await?
            .ok_or_else(HostError::key_filling);
    }
    let records = host.records()?;
    let executor = records.query_executor();
    // The schema a read through an alternate key waits on, by its stored name.
    let mut waited = req.query.clone();
    if let Some(canonical) = resolve_schema_name(host, &waited.schema_name)? {
        waited.schema_name = canonical;
    }
    let deadline = std::time::Instant::now() + fold_db::fold_db_core::query::fill_wait::FILL_WAIT;
    for _ in 0..FILL_TRIES {
        // The view of the request is taken after the key it reads through is
        // filled. A fill that began or ended during the read moved the
        // epoch: the entries of that view may be incomplete, so read again
        // within the single shared FILL_WAIT budget.
        let epoch = executor.await_key_fill_until(&waited, deadline).await?;
        if let Some(out) = execute_in_view(host, req.clone(), Some(epoch), &mut after).await? {
            return Ok(out);
        }
    }
    Err(HostError::key_filling())
}

fn is_retryable_fill_view_error(err: &HostError) -> bool {
    err.status == 400
        && err.code.is_none()
        && fold_db::fold_db_core::query::fill_wait::is_stale_alternate_view_error(&err.message)
}

/// Run one query and its post-processing in one read view of the store.
async fn execute_in_view<T, F, Fut>(
    host: &Host,
    req: QueryRequest,
    expected_epoch: Option<u64>,
    after: &mut F,
) -> Result<Option<T>, HostError>
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<T, HostError>>,
{
    let records = host.records()?;
    let executor = records.query_executor();
    records
        .db_ops()
        .read_scope()
        .await
        .map_err(|e| HostError::new(503, e.to_string()))?
        .run_result(Box::pin(async {
            let page = match execute_query_scoped(host, req).await {
                Ok(page) => page,
                Err(err)
                    if is_retryable_fill_view_error(&err)
                        && expected_epoch.is_some_and(|epoch| executor.fill_epoch() != epoch) =>
                {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            };
            if expected_epoch.is_some_and(|epoch| executor.fill_epoch() != epoch) {
                return Ok(None);
            }
            after(page).await.map(Some)
        }))
        .await
}

async fn execute_query_scoped(host: &Host, mut req: QueryRequest) -> Result<Value, HostError> {
    if req.offset.unwrap_or(0) != 0 {
        return Err(HostError::new(
            400,
            "offset paging is not supported; use a cursor",
        ));
    }
    let Some(canonical) = resolve_schema_name(host, &req.query.schema_name)? else {
        return Err(HostError::schema_absent(format!(
            "no schema is named {}",
            req.query.schema_name
        )));
    };
    req.query.schema_name = canonical;
    if req.query.filter.is_none() {
        return Err(HostError::new(400, "a query requires a key filter"));
    }
    if req.query.key_name.is_some() {
        return alternate_execute(host, req).await;
    }
    let records = host.records()?;
    let cmp: Option<Arc<KeyComparisonContext>> = records
        .schema_manager()
        .resolve_schema(&req.query.schema_name)
        .await?
        .map(|s| records.db_ops().records().key_comparison_context(&s))
        .transpose()?;
    let (query, cursor, binding) = prepare_comparison(req.query, req.cursor, cmp.as_deref())?;
    let limit = clamp_request_limit(req.limit);
    let fut = execute_primary_query(host, query, limit, cursor, binding, req.response_format);
    if let Some(c) = cmp {
        c.run(fut).await
    } else {
        fut.await
    }
}

async fn alternate_execute(host: &Host, req: QueryRequest) -> Result<Value, HostError> {
    let records = host.records()?;
    let exec = records.query_executor();
    let limit = clamp_request_limit(req.limit);
    if req.response_format == QueryResponseFormat::Keys {
        let page = exec
            .query_alternate_key_page(req.query, limit, req.cursor)
            .await?;
        return format_alternate_keys(page, limit);
    }
    format_alternate_page(
        exec.query_alternate_page(req.query, limit, req.cursor)
            .await?,
        req.response_format == QueryResponseFormat::Values,
        limit,
    )
}

async fn execute_primary_query(
    host: &Host,
    query: Query,
    limit: usize,
    cursor: Option<KeyValue>,
    binding: Option<String>,
    fmt: QueryResponseFormat,
) -> Result<Value, HostError> {
    let overfetch = limit.saturating_add(1);
    let window = match cursor {
        Some(after) => KeyWindow::after(after, overfetch),
        None => KeyWindow::offset(0, overfetch),
    };
    let records = host.records()?;
    let exec = records.query_executor();
    let (mut results, end) = if fmt == QueryResponseFormat::Keys {
        let (keys, end) =
            fold_db::db_operations::with_query_page_tally(exec.query_window_keys(query, window))
                .await;
        (key_rows(keys?), end)
    } else {
        let (result, end) =
            fold_db::db_operations::with_query_page_tally(exec.query_window(query, window)).await;
        (
            format_rows(result?, fmt == QueryResponseFormat::Values),
            end,
        )
    };
    sort_rows(
        &mut results,
        KeyComparisonContext::capture_current_range_comparison().as_ref(),
    )?;
    Ok(cursor_payload(results, limit, end.resume, binding))
}

fn prepare_comparison(
    mut query: Query,
    cursor: Option<QueryCursor>,
    cmp: Option<&KeyComparisonContext>,
) -> Result<(Query, Option<KeyValue>, Option<String>), HostError> {
    if let Some(c) = cmp {
        query.filter = c.canonical_filter(query.filter.take())?;
    }
    let binding = cmp
        .map(|c| c.cursor_binding(&(&query.filter, &query.sort_order)))
        .transpose()?;
    if let Some(c) = cursor.as_ref() {
        match c.comparison.as_deref() {
            Some(recv) if binding.as_deref() != Some(recv) => {
                return Err(HostError::new(
                    409,
                    "cursor comparison context changed; restart from the first page",
                ));
            }
            None if cmp.is_some() => {
                return Err(HostError::new(
                    409,
                    "a cursor without its comparison tag cannot continue; restart from the first page",
                ));
            }
            _ => {}
        }
    }
    let cursor = cursor
        .map(|c| {
            if let Some(cx) = cmp {
                cx.canonical_key(c.into_key())
            } else {
                Ok(c.into_key())
            }
        })
        .transpose()?;
    Ok((query, cursor, binding))
}
