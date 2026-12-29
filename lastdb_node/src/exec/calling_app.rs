//! App grants. The owner registers one app on the owner socket. The value in
//! `X-LastDB-App` is the app id. The app socket admits only a request that
//! names a registered app, serves it only the app API, and holds it to the
//! grant.

use std::sync::Arc;

use fold_db::access::AccessContext;
use lastdb_api::limits::headers::X_LASTDB_APP;
use lastdb_api::route::{AppBindRoute, Surface};
use lastdb_api::{
    AppRegisterAccess, AppRegisterNameList, AppRegisterReply, AppRegisterRequest,
    AppUnregisterReply, AppUnregisterRequest, Error, ErrorCode,
};

use super::app_bindings::{AppBinding, AppBindings};
use super::reply::{error_reply, reply, HostError};
use crate::host::app_grants::{AppGrant, RegisterError, SchemaGrant};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::{self, Routed};

const HEADER: &str = X_LASTDB_APP;

struct AppCall {
    grant: Arc<AppGrant>,
    database: Option<Arc<str>>,
}

tokio::task_local! {
    static ACTIVE_APP: AppCall;
}

/// The app a request belongs to. `None` on the owner socket, which is not limited.
pub(in crate::exec) fn active_app() -> Option<Arc<AppGrant>> {
    ACTIVE_APP.try_with(|call| Arc::clone(&call.grant)).ok()
}

pub(in crate::exec) fn active_database() -> Option<Arc<str>> {
    ACTIVE_APP
        .try_with(|call| call.database.clone())
        .ok()
        .flatten()
}

fn into_grant(list: AppRegisterNameList) -> Result<SchemaGrant, HostError> {
    match list {
        // AllSchemas parses only from "*", so the marker needs no second check.
        AppRegisterNameList::All(_) => Ok(SchemaGrant::All),
        AppRegisterNameList::Names(names) => Ok(SchemaGrant::Names(names)),
    }
}

/// `POST /api/v2/apps/register` on the owner socket: register one app with the app API version
/// its manifest declares. The reply's `app` is the app id. There is no expiry.
pub(in crate::exec) fn register(
    body: AppRegisterRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<AppRegisterReply, Error> {
    if !ctx.is_owner {
        return Err(
            HostError::new(ErrorCode::PermissionDenied, "the owner registers an app").into(),
        );
    }
    if !app_identity_crypto::valid_app_id(&body.app) {
        return Err(HostError::new(ErrorCode::InvalidRequest, "invalid app id").into());
    }
    let data_dir = match body.data.as_deref() {
        None => None,
        Some(data) => Some(super::app_data::accept(&host.home, &body.app, data)?),
    };
    let app = body.app.clone();
    let AppRegisterAccess {
        read,
        write,
        extensions,
    } = body.access;
    host.app_grants
        .register(AppGrant::new(
            body.app,
            body.app_api_version,
            into_grant(read)?,
            into_grant(write)?,
            extensions,
            data_dir,
        ))
        .map_err(|error| register_error(&error))?;
    Ok(AppRegisterReply { app })
}

fn register_error(error: &RegisterError) -> HostError {
    match error {
        RegisterError::Invalid => HostError::new(ErrorCode::InvalidRequest, "invalid app grant"),
        RegisterError::Limit => HostError::new(ErrorCode::Busy, "app grant limit reached"),
        RegisterError::Store => HostError::internal("could not store the app grant"),
    }
}

/// `POST /api/v2/apps/unregister` on the owner socket: drop one app's grant.
///
/// The route is `unregister` because it undoes `register` and nothing else.
/// The node does not delete the app's files or its records. No stored grant
/// answers success with `removed: false`. The reply's `app` is the app id
/// the request sent.
pub(in crate::exec) fn unregister(
    body: AppUnregisterRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<AppUnregisterReply, Error> {
    if !ctx.is_owner {
        return Err(
            HostError::new(ErrorCode::PermissionDenied, "the owner unregisters an app").into(),
        );
    }
    if !app_identity_crypto::valid_app_id(&body.app) {
        return Err(HostError::new(ErrorCode::InvalidRequest, "invalid app id").into());
    }
    let removed = host
        .app_grants
        .unregister(&body.app)
        .map_err(|error| register_error(&error))?;
    Ok(AppUnregisterReply {
        app: body.app,
        removed,
    })
}

/// A client may signal that a person is waiting for a read. This hint is scoped
/// to the socket worker and has no role in resolving the grant below.
#[cfg(target_os = "macos")]
pub(super) fn foreground(req: &UdsRequest) -> Option<crate::lastdb_uds::scheduling::Foreground> {
    use lastdb_api::limits::headers::X_LASTDB_CLIENT;
    use lastdb_api::route::{ChangesRoute, ReadRoute, Route};

    if req.method != ReadRoute::METHOD.as_str()
        || !matches!(req.target.as_str(), ReadRoute::PATH | ChangesRoute::PATH)
    {
        return None;
    }
    let client = req.header(X_LASTDB_CLIENT)?;
    if client.len() > 64 || client.strip_suffix(".foreground")?.is_empty() {
        return None;
    }
    crate::lastdb_uds::scheduling::Foreground::enter()
}

/// Serve one request on the app socket.
pub(in crate::exec) fn serve(
    handle: &tokio::runtime::Handle,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    binding: Option<&AppBinding>,
    app_bindings: Option<&AppBindings>,
) -> UdsResponse {
    let routed = uds_router::route(req);
    if let Routed::Route(matched) = &routed {
        if let Some(refusal) = super::route_body::query_refusal(matched.info, req) {
            return error_reply(refusal);
        }
    }
    let grant = match (req.header(HEADER), binding) {
        (Some(app_id), _) => host.app_grants.get(app_id),
        (None, Some(bound)) => host.app_grants.get(bound.app_id()),
        (None, None) => None,
    };
    let Some(grant) = grant else {
        return error_reply(Error::new(
            ErrorCode::PermissionDenied,
            "the app socket needs a registered app",
        ));
    };
    let matched = match routed {
        Routed::Route(m) if m.info.surface == Surface::App => m,
        Routed::MethodNotAllowed { allow } => {
            return uds_router::method_not_allowed_response(&allow);
        }
        _ => {
            return error_reply(Error::new(
                ErrorCode::NotFound,
                "the app socket serves only the app API",
            ));
        }
    };
    let call = match binding {
        Some(binding) => match binding.grant(&grant) {
            Ok(scoped) => AppCall {
                grant: Arc::new(scoped),
                database: binding.database.clone(),
            },
            Err(error) => return error_reply(error.into()),
        },
        None => AppCall {
            grant,
            database: None,
        },
    };
    let _active_binding = binding.map(AppBinding::enter);
    if matched.is::<AppBindRoute>() {
        return match (app_bindings, super::route_body::json::<AppBindRoute>(req)) {
            (Some(bindings), Ok(request)) => reply::<AppBindRoute>(bindings.app_bind_route(
                request,
                req,
                host,
                Some(&call.grant),
            )),
            (None, _) => error_reply(Error::new(
                ErrorCode::Busy,
                "app database bindings are unavailable",
            )),
            (_, Err(error)) => error_reply(error),
        };
    }
    handle.block_on(ACTIVE_APP.scope(call, super::execute_route(&matched, req, ctx, host)))
}
