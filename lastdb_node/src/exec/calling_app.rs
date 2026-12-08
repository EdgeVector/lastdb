//! App grants. The owner registers one app on the owner socket. The value in
//! `X-LastDB-App` is the app id. The app socket admits only a request that
//! names a registered app, serves it only the app API, and holds it to the
//! grant.

use std::sync::Arc;

use fold_db::access::AccessContext;
use lastdb_api::limits::headers::X_LASTDB_APP;
use lastdb_api::{
    AppRegisterAccess, AppRegisterNameList, AppRegisterReply, AppRegisterRequest,
    AppUnregisterReply, AppUnregisterRequest,
};

use super::app_api;
use super::app_bindings::{AppBinding, AppBindings};
use super::reply::{json_ok, render, HostError};
use crate::host::app_grants::{AppGrant, RegisterError, SchemaGrant};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::{self, ControlRoute, DataRoute};

const HEADER: &str = X_LASTDB_APP;
const MAX_REGISTER_BODY: usize = 256 * 1024;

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
        AppRegisterNameList::All(marker) if marker == app_identity_crypto::ALL_SCHEMAS => {
            Ok(SchemaGrant::All)
        }
        AppRegisterNameList::All(_) => Err(HostError::new(400, "invalid app grant")),
        AppRegisterNameList::Names(names) => Ok(SchemaGrant::Names(names)),
    }
}

/// `POST /api/apps/register` on the owner socket: register one app.
/// The reply's `app` is the app id. There is no expiry.
pub(in crate::exec) fn register_route(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let result = (|| {
        if !ctx.is_owner {
            return Err(HostError::new(403, "the owner registers an app"));
        }
        if req.body.len() > MAX_REGISTER_BODY {
            return Err(HostError::new(413, "app registration request is too large"));
        }
        let body: AppRegisterRequest = serde_json::from_slice(&req.body).map_err(|error| {
            HostError::new(400, format!("invalid app registration request: {error}"))
        })?;
        if !app_identity_crypto::valid_app_id(&body.app) {
            return Err(HostError::new(400, "invalid app id"));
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
                into_grant(read)?,
                into_grant(write)?,
                extensions,
                data_dir,
            ))
            .map_err(|error| register_error(&error))?;
        Ok(AppRegisterReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            app,
        })
    })();
    match result {
        Ok(reply) => json_ok(&reply),
        Err(err) => render(Err(err), ctx),
    }
}

fn register_error(error: &RegisterError) -> HostError {
    match error {
        RegisterError::Invalid => HostError::new(400, "invalid app grant"),
        RegisterError::Limit => HostError::new(503, "app grant limit reached"),
        RegisterError::Store => HostError::internal("could not store the app grant"),
    }
}

/// `POST /api/apps/unregister` on the owner socket: drop one app's grant.
///
/// The route is `unregister` because it undoes `register` and nothing else.
/// The node does not delete the app's files or its records. No stored grant
/// answers success with `removed: false`. The reply's `app` is the app id
/// the request sent.
pub(in crate::exec) fn unregister_route(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let result = (|| {
        if !ctx.is_owner {
            return Err(HostError::new(403, "the owner unregisters an app"));
        }
        if req.body.len() > MAX_REGISTER_BODY {
            return Err(HostError::new(413, "app unregister request is too large"));
        }
        let body: AppUnregisterRequest = serde_json::from_slice(&req.body).map_err(|error| {
            HostError::new(400, format!("invalid app unregister request: {error}"))
        })?;
        if !app_identity_crypto::valid_app_id(&body.app) {
            return Err(HostError::new(400, "invalid app id"));
        }
        let removed = host
            .app_grants
            .unregister(&body.app)
            .map_err(|error| register_error(&error))?;
        Ok(AppUnregisterReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            app: body.app,
            removed,
        })
    })();
    match result {
        Ok(reply) => json_ok(&reply),
        Err(err) => render(Err(err), ctx),
    }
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
    if matches!(routed, ControlRoute::Version)
        && binding.is_some_and(|b| b.has_active_grant(&host.app_grants))
    {
        return uds_router::version_response();
    }
    let grant = match (req.header(HEADER), binding) {
        (Some(app_id), _) => host.app_grants.get(app_id),
        (None, Some(bound)) => host.app_grants.get(bound.app_id()),
        (None, None) => None,
    };
    let Some(grant) = grant else {
        return app_api::refuse(403, "the app socket needs a registered app");
    };
    let ControlRoute::Data(
        route @ (DataRoute::V1Read
        | DataRoute::V1Write
        | DataRoute::V1AppBind
        | DataRoute::V1Changes
        | DataRoute::V1Databases
        | DataRoute::V1Mailbox),
    ) = routed
    else {
        return app_api::refuse(404, "the app socket serves only the app API");
    };
    let call = match binding {
        Some(binding) => match binding.grant(&grant) {
            Ok(scoped) => AppCall {
                grant: Arc::new(scoped),
                database: binding.database.clone(),
            },
            Err(error) => return app_api::fail(&error),
        },
        None => AppCall {
            grant,
            database: None,
        },
    };
    let _active_binding = binding.map(AppBinding::enter);
    if route == DataRoute::V1AppBind {
        return match app_bindings {
            Some(bindings) => bindings.app_bind_route(req, host, Some(&call.grant)),
            None => app_api::refuse(503, "app database bindings are unavailable"),
        };
    }
    handle.block_on(ACTIVE_APP.scope(
        call,
        super::execute_data_route_with_timeout(route, req, ctx, host),
    ))
}
