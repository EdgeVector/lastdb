//! The macros that turn the route table in the parent module into marker types,
//! [`super::ROUTES`] and the OpenAPI schema registration. Each expands in the parent module,
//! so the names it uses resolve there.

macro_rules! route_responses {
    ($reply:ident;) => {
        &[RouteResponse { status: "200", schema: stringify!($reply) }]
    };
    ($reply:ident; $($status:literal $ok:ident),+) => {
        &[$(RouteResponse { status: $status, schema: stringify!($ok) }),+]
    };
}

macro_rules! route_batch {
    (@sum) => {
        None
    };
    (@sum $sum:literal) => {
        Some($sum)
    };
    () => {
        None
    };
    (@split max) => {
        true
    };
    (@split whole) => {
        false
    };
    ($field:literal => $reply:literal $mode:ident $limit:ident $(sum $sum:literal)?) => {
        Some(BatchLimit {
            field: $field,
            reply_field: $reply,
            limit: $limit,
            constant: stringify!($limit),
            sum_field: route_batch!(@sum $($sum)?),
            split: route_batch!(@split $mode),
        })
    };
}

macro_rules! route_item_retry {
    () => {
        false
    };
    (items) => {
        true
    };
}

macro_rules! route_request_name {
    (None, $req:ident) => {
        ""
    };
    ($body:ident, $req:ident) => {
        stringify!($req)
    };
}

#[cfg(feature = "schema")]
macro_rules! route_register_request {
    ($generator:ident, Json, $req:ident) => {
        let _ = $generator.subschema_for::<$req>();
    };
    ($generator:ident, OptionalJson, $req:ident) => {
        let _ = $generator.subschema_for::<$req>();
    };
    ($generator:ident, $body:ident, $req:ident) => {};
}

#[cfg(feature = "schema")]
macro_rules! route_query_schema {
    ($operation_id:ident, $id:literal, Query, $req:ident) => {
        if $operation_id == $id {
            return Some(schemars::schema_for!($req));
        }
    };
    ($operation_id:ident, $id:literal, $body:ident, $req:ident) => {};
}

macro_rules! routes {
    ($(
        $marker:ident: $surface:ident $method:ident $path:expr, $id:literal,
        $body:ident($req:ident) => $reply:ident $([$($status:literal $ok:ident),+])?,
        headers [$($header:expr),*],
        $(batch $bfield:literal => $breply:literal $bmode:ident $blimit:ident $(sum $bsum:literal)?,)?
        $(retry $item_retry:ident,)?
        $(action $decode:ident,)?
        $summary:literal;
    )+) => {
        $(
            #[doc = $summary]
            #[doc = ""]
            #[doc = concat!("`", stringify!($method), " ", $path, "`, operation id `", $id, "`.")]
            #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
            pub struct $marker;

            impl Route for $marker {
                const METHOD: Method = Method::$method;
                const PATH: &'static str = $path;
                const INFO: RouteInfo = RouteInfo {
                    method: Method::$method,
                    path: $path,
                    surface: Surface::$surface,
                    operation_id: $id,
                    summary: $summary,
                    body: Body::$body,
                    request: route_request_name!($body, $req),
                    reply: stringify!($reply),
                    responses: route_responses!($reply; $($($status $ok),+)?),
                    headers: &[CLIENT_HEADER, $($header),*],
                    batch: route_batch!($($bfield => $breply $bmode $blimit $(sum $bsum)?)?),
                    item_retry: route_item_retry!($($item_retry)?),
                };
                type Request = $req;
                type Reply = $reply;
                $(
                    fn decode_for(request: &$req, status: u16, payload: &[u8]) -> Option<serde_json::Result<$reply>> {
                        Self::INFO.responses.iter().any(|r| r.status.parse::<u16>().ok() == Some(status))
                            .then(|| request.$decode(payload))
                    }
                )?
                $(
                    fn decode_for(request: &$req, status: u16, payload: &[u8]) -> Option<serde_json::Result<$reply>> {
                        Self::decode_success(status, payload).map(|parsed| {
                            parsed.and_then(|reply| {
                                if request.matches_reply(&reply) {
                                    Ok(reply)
                                } else {
                                    Err(serde::de::Error::custom(concat!("reply inconsistent with submitted ", $bfield)))
                                }
                            })
                        })
                    }
                )?
                $(
                    fn decode_success(status: u16, payload: &[u8]) -> Option<serde_json::Result<Self::Reply>> {
                        $(
                            if $status.parse::<u16>().ok() == Some(status) {
                                return Some(serde_json::from_slice::<$ok>(payload).map(Self::Reply::from));
                            }
                        )+
                        None
                    }
                )?
            }
        )+

        /// Every route of both sockets: app routes first, then owner routes.
        pub const ROUTES: &[RouteInfo] = &[$(<$marker as Route>::INFO),+];

        /// Register the request and response schemas of every route of `surface`.
        #[cfg(feature = "schema")]
        pub fn register_schemas(generator: &mut schemars::SchemaGenerator, surface: Surface) {
            $(
                if Surface::$surface == surface {
                    route_register_request!(generator, $body, $req);
                    let _ = generator.subschema_for::<$reply>();
                    $($( let _ = generator.subschema_for::<$ok>(); )+)?
                }
            )+
        }

        /// The query parameter schema of a route whose body is [`Body::Query`].
        #[cfg(feature = "schema")]
        pub fn query_schema(operation_id: &str) -> Option<schemars::Schema> {
            $( route_query_schema!(operation_id, $id, $body, $req); )+
            None
        }
    };
}

// Keep the published marker names, operation IDs and route order. Only the
// database selector differs between the two paths of each operation.
macro_rules! database_routes {
    ({ $($single:tt)* } $(
        $default:ident, $named:ident: $method:ident $suffix:literal, $id:literal, $named_id:literal,
        $body:ident($req:ident) => $reply:ident,
        headers $headers:tt,
        $summary:literal;
    )+) => {
        routes! {
            $($single)*
            $(
                $default: Owner $method owner_path!($suffix), $id,
                    $body($req) => $reply, headers $headers, $summary;
            )+
            $(
                $named: Owner $method owner_path!(concat!("/databases/{database}", $suffix)), $named_id,
                    $body($req) => $reply, headers $headers, $summary;
            )+
        }
    };
}
