//! Request bodies and query strings of the contract routes, parsed into the contract request
//! types. A body or a query parameter the request type does not name is refused with 400.

use lastdb_api::{
    BackupSnapshotQuery, DeleteLedgerQuery, EmptyObject, Error, ErrorCode, ListSchemasQuery,
    NoRequest,
};
use serde::de::DeserializeOwned;

use super::wire::query_pairs;
use crate::lastdb_uds::uds_http::UdsRequest;

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidRequest, message)
}

fn path(req: &UdsRequest) -> &str {
    req.target.split(['?', '#']).next().unwrap_or(&req.target)
}

/// A required JSON body (`Body::Json`).
pub(in crate::exec) fn json<T: DeserializeOwned>(req: &UdsRequest) -> Result<T, Error> {
    serde_json::from_slice(&req.body)
        .map_err(|error| invalid(format!("invalid {} body: {error}", path(req))))
}

/// An optional JSON body (`Body::OptionalJson`): an empty body is the default request.
pub(in crate::exec) fn optional_json<T: DeserializeOwned + Default>(
    req: &UdsRequest,
) -> Result<T, Error> {
    if req.body.is_empty() {
        Ok(T::default())
    } else {
        json(req)
    }
}

/// No body (`Body::None`). An empty JSON object is the same as no body.
pub(in crate::exec) fn no_body(req: &UdsRequest) -> Result<NoRequest, Error> {
    if req.body.is_empty() || serde_json::from_slice::<EmptyObject>(&req.body).is_ok() {
        Ok(NoRequest)
    } else {
        Err(invalid(format!("{} takes no request body", path(req))))
    }
}

fn unknown_parameter(key: &str) -> Error {
    invalid(format!("unknown query parameter {key}"))
}

fn flag(key: &str, value: &str) -> Result<bool, Error> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid(format!(
            "query parameter {key} must be true or false"
        ))),
    }
}

/// The query of `GET /api/schemas`.
pub(in crate::exec) fn list_schemas_query(req: &UdsRequest) -> Result<ListSchemasQuery, Error> {
    let mut query = ListSchemasQuery::default();
    for (key, value) in query_pairs(&req.target) {
        match key {
            "include_full" => query.include_full = Some(flag(key, &value)?),
            "include_definition_ids" => query.include_definition_ids = Some(flag(key, &value)?),
            "include_definitions" => query.include_definitions = Some(flag(key, &value)?),
            _ => return Err(unknown_parameter(key)),
        }
    }
    Ok(query)
}

/// The query of `GET /api/backup/snapshot`.
pub(in crate::exec) fn backup_snapshot_query(
    req: &UdsRequest,
) -> Result<BackupSnapshotQuery, Error> {
    let mut query = BackupSnapshotQuery::default();
    for (key, value) in query_pairs(&req.target) {
        match key {
            "database" => query.database = Some(value),
            "nonce" => query.nonce = Some(value),
            "reclaim" => query.reclaim = Some(value),
            _ => return Err(unknown_parameter(key)),
        }
    }
    Ok(query)
}

/// The query of `GET /api/db/delete-ledger`.
pub(in crate::exec) fn delete_ledger_query(req: &UdsRequest) -> Result<DeleteLedgerQuery, Error> {
    let mut query = DeleteLedgerQuery::default();
    for (key, value) in query_pairs(&req.target) {
        match key {
            "limit" => {
                query.limit = Some(
                    value
                        .parse()
                        .map_err(|_| invalid("query parameter limit must be a whole number"))?,
                );
            }
            _ => return Err(unknown_parameter(key)),
        }
    }
    Ok(query)
}
