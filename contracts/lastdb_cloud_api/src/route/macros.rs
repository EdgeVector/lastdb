//! Macros that turn the cloud route table into marker types, [`super::ROUTES`], and schema
//! registration for OpenAPI.

macro_rules! route_request_name {
    (None, $req:ident) => {
        ""
    };
    ($body:ident, $req:ident) => {
        stringify!($req)
    };
}

macro_rules! route_reply_name {
    (NoRequest) => {
        ""
    };
    ($reply:ident) => {
        stringify!($reply)
    };
}

#[cfg(feature = "schema")]
macro_rules! route_register_request {
    ($generator:ident, Json, $req:ident) => {
        let _ = $generator.subschema_for::<$req>();
    };
    ($generator:ident, $body:ident, $req:ident) => {};
}

#[cfg(feature = "schema")]
macro_rules! route_register_reply {
    ($generator:ident, NoRequest) => {};
    ($generator:ident, $reply:ident) => {
        let _ = $generator.subschema_for::<$reply>();
    };
}

macro_rules! cloud_routes {
    ($(
        $marker:ident: $method:ident $path:expr, $id:literal,
        $body:ident($req:ident) => $reply:ident,
        auth $auth:ident,
        path_params [$($param:expr),*],
        responses [$($status:literal : $desc:literal => $resp:expr),+ $(,)?],
        contract_only $contract_only:literal,
        mailbox_origin $mailbox_origin:literal,
        $(idempotent $idempotent:literal,)?
        $summary:literal;
    )+) => {
        $(
            #[doc = $summary]
            #[doc = ""]
            #[doc = concat!("`", stringify!($method), "` route, operation id `", $id, "`.")]
            #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
            pub struct $marker;

            impl Route for $marker {
                const METHOD: Method = Method::$method;
                const PATH: &'static str = $path;
                const INFO: RouteInfo = RouteInfo {
                    method: Method::$method,
                    path: $path,
                    operation_id: $id,
                    summary: $summary,
                    auth: Auth::$auth,
                    body: Body::$body,
                    request: route_request_name!($body, $req),
                    reply: route_reply_name!($reply),
                    path_params: &[$($param),*],
                    responses: &[$(
                        RouteResponse {
                            status: $status,
                            description: $desc,
                            body: $resp,
                        }
                    ),+],
                    contract_only: $contract_only,
                    mailbox_origin: $mailbox_origin,
                    idempotent: false $(|| $idempotent)?,
                };
                type Request = $req;
                type Reply = $reply;
            }
        )+

        /// Every non-relay LastDB Cloud HTTP route, in document order.
        pub const ROUTES: &[RouteInfo] = &[$(<$marker as Route>::INFO),+];

        /// Register request and success-reply schemas of every JSON route.
        #[cfg(feature = "schema")]
        pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
            $(
                route_register_request!(generator, $body, $req);
                route_register_reply!(generator, $reply);
            )+
        }
    };
}
