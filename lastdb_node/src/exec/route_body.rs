//! Request bodies and query strings of the contract routes, parsed into the request type of
//! the route marker. Each parser names the route `R` and returns `R::Request`, and refuses at
//! compile time a route whose contract body kind is another one. A body or a query parameter
//! the request type does not name is refused.

use lastdb_api::route::{Body, RouteInfo};
use lastdb_api::{Error, ErrorCode, NoRequest, Route};
use serde::de::DeserializeOwned;

use crate::lastdb_uds::uds_http::UdsRequest;

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidRequest, message)
}

/// The code of a serde refusal, on every route of both sockets: `unknown_fields` when the
/// request names a field or a variant its type does not have, `invalid_request` otherwise.
pub(in crate::exec) fn refusal_code(message: &str) -> ErrorCode {
    if message.contains("unknown field") || message.contains("unknown variant") {
        ErrorCode::UnknownFields
    } else {
        ErrorCode::InvalidRequest
    }
}

/// A serde refusal: `unknown_fields` when the request names a field its type does not have.
fn refused(what: &str, path: &str, error: &impl std::fmt::Display) -> Error {
    let message = format!("invalid {path} {what}: {error}");
    Error::new(refusal_code(&message), message)
}

fn path(req: &UdsRequest) -> &str {
    req.target.split(['?', '#']).next().unwrap_or(&req.target)
}

/// The query string of the request target, without the `?`. Empty when there is none.
fn query(req: &UdsRequest) -> &str {
    let target = req.target.split('#').next().unwrap_or(&req.target);
    target.split_once('?').map_or("", |(_, query)| query)
}

/// The refusal of a query string on a route whose request is not [`Body::Query`]. Only a
/// query route names query parameters; every other route takes none.
pub(in crate::exec) fn query_refusal(info: &RouteInfo, req: &UdsRequest) -> Option<Error> {
    if info.body == Body::Query || query(req).is_empty() {
        return None;
    }
    Some(Error::new(
        ErrorCode::UnknownFields,
        format!("{} takes no query parameters", path(req)),
    ))
}

/// A required JSON body (`Body::Json`).
pub(in crate::exec) fn json<R: Route>(req: &UdsRequest) -> Result<R::Request, Error>
where
    R::Request: DeserializeOwned,
{
    const { assert!(matches!(R::INFO.body, Body::Json)) };
    serde_json::from_slice(&req.body).map_err(|error| refused("body", path(req), &error))
}

/// An optional JSON body (`Body::OptionalJson`): an empty body is the default request.
pub(in crate::exec) fn optional_json<R: Route>(req: &UdsRequest) -> Result<R::Request, Error>
where
    R::Request: DeserializeOwned + Default,
{
    const { assert!(matches!(R::INFO.body, Body::OptionalJson)) };
    if req.body.is_empty() {
        return Ok(R::Request::default());
    }
    serde_json::from_slice(&req.body).map_err(|error| refused("body", path(req), &error))
}

/// No body (`Body::None`). Only an empty body is accepted.
pub(in crate::exec) fn no_body<R: Route<Request = NoRequest>>(
    req: &UdsRequest,
) -> Result<NoRequest, Error> {
    const { assert!(matches!(R::INFO.body, Body::None)) };
    if req.body.is_empty() {
        Ok(NoRequest)
    } else {
        Err(invalid(format!("{} takes no request body", path(req))))
    }
}

/// The query parameters of a `Body::Query` route, read into its closed query type. No body.
pub(in crate::exec) fn query_params<R: Route>(req: &UdsRequest) -> Result<R::Request, Error>
where
    R::Request: DeserializeOwned,
{
    const { assert!(matches!(R::INFO.body, Body::Query)) };
    if !req.body.is_empty() {
        return Err(invalid(format!("{} takes no request body", path(req))));
    }
    serde_urlencoded::from_str(query(req)).map_err(|error| refused("query", path(req), &error))
}

/// A request that carries a schema declaration.
pub(in crate::exec) trait Declares {
    fn declared_schema(&self) -> &lastdb_api::DatabasesSchema;
}

impl Declares for lastdb_api::AppDeclareSchemaRequest {
    fn declared_schema(&self) -> &lastdb_api::DatabasesSchema {
        &self.schema
    }
}

impl Declares for lastdb_api::SeedSystemSchemaRequest {
    fn declared_schema(&self) -> &lastdb_api::DatabasesSchema {
        &self.schema
    }
}

/// A required JSON body that declares a schema. The declaration types also appear in
/// replies, so they read unknown members tolerantly; a declaration the node receives is
/// still refused when it names a member the contract does not have.
pub(in crate::exec) fn strict<R: Route>(req: &UdsRequest) -> Result<R::Request, Error>
where
    R::Request: DeserializeOwned + Declares,
{
    let request = json::<R>(req)?;
    super::declared_members::known_schema_members(&req.body, request.declared_schema()).map_err(
        |message| {
            Error::new(
                ErrorCode::UnknownFields,
                format!("invalid {} body: {message}", path(req)),
            )
        },
    )?;
    Ok(request)
}
