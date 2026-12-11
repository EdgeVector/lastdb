//! Every route of the app socket and the owner socket, as types.
//!
//! Each route is one zero-sized marker type that implements [`Route`]: its method, its
//! path, its request type and its success reply type. [`ROUTES`] lists every route with the
//! same facts as plain data. A server handler, the CLI and both SDKs bind to these
//! markers; the OpenAPI generator builds `paths` from [`ROUTES`].
//!
//! Marker names are the PascalCase operation id plus `Route`: operation id `read` is
//! [`ReadRoute`], `databaseListSchemas` is [`DatabaseListSchemasRoute`]. A route under
//! `/api/databases/{database}/` has the operation id of the unscoped route with the prefix
//! `database`.

use serde::{Deserialize, Serialize};

use crate::limits::headers::{
    IDEMPOTENCY_KEY, X_LASTDB_APP, X_LASTDB_CLIENT, X_LASTDB_CONSUMER_PID, X_LASTDB_LAUNCHER_DIR,
    X_LASTDB_REGISTER_ONLY,
};
use crate::limits::{MAX_MUTATIONS, READS_PER_REQUEST};

/// HTTP method of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    Get,
    Post,
}

impl Method {
    /// The method as HTTP spells it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

/// The socket that serves a route. The owner socket also serves every app route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Surface {
    /// The app socket (`apps.sock`) and the owner socket.
    App,
    /// The owner socket (`owner.sock`) only.
    Owner,
}

/// How a route carries its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Body {
    /// A required JSON body of the request type.
    Json,
    /// An optional JSON body of the request type. An empty body is the type's default.
    OptionalJson,
    /// Query parameters named by the fields of the request type. No body.
    Query,
    /// No body and no query parameters. The request type is [`NoRequest`].
    None,
}

/// The request type of a route that takes no request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct NoRequest;

/// One route: method, path, request type and success reply type.
pub trait Route {
    /// HTTP method.
    const METHOD: Method;
    /// Path template. `{database}` and `{name}` are path parameters.
    const PATH: &'static str;
    /// The facts of this route as data.
    const INFO: RouteInfo;
    /// The request type ([`NoRequest`] when the route takes none).
    type Request;
    /// The success reply type.
    type Reply;
}

/// Where a client takes the value of a request header from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeaderSource {
    /// The client's own label.
    ClientName,
    /// The app id the client acts as (see [`crate::limits::sockets::SOCKET_RULE`]).
    AppId,
    /// The id of the calling process.
    ProcessId,
    /// The caller passes the value with the one call.
    Caller,
}

impl HeaderSource {
    /// The name the OpenAPI documents use (`x-lastdb-header-source`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClientName => "client_name",
            Self::AppId => "app_id",
            Self::ProcessId => "process_id",
            Self::Caller => "caller",
        }
    }
}

/// One request header a route reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RouteHeader {
    pub name: &'static str,
    /// The node refuses the request without it.
    pub required: bool,
    pub source: HeaderSource,
}

/// `X-LastDB-Client`, read by every route for `GET /api/ops`.
pub const CLIENT_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_CLIENT,
    required: false,
    source: HeaderSource::ClientName,
};

/// `X-LastDB-App`. The app socket requires it on every route (the `app` security scheme);
/// a bound capability socket and the owner socket do not.
pub const APP_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_APP,
    required: false,
    source: HeaderSource::AppId,
};

/// `Idempotency-Key`, a retry key the caller chooses.
pub const IDEMPOTENCY_HEADER: RouteHeader = RouteHeader {
    name: IDEMPOTENCY_KEY,
    required: false,
    source: HeaderSource::Caller,
};

/// `X-LastDB-Consumer-Pid`, the process that keeps a bound socket alive.
pub const CONSUMER_PID_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_CONSUMER_PID,
    required: false,
    source: HeaderSource::ProcessId,
};

/// `X-LastDB-Launcher-Dir`, the launcher directory an app bind registers.
pub const LAUNCHER_DIR_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_LAUNCHER_DIR,
    required: false,
    source: HeaderSource::Caller,
};

/// `X-LastDB-Register-Only`: `1` registers the launcher directory without binding.
pub const REGISTER_ONLY_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_REGISTER_ONLY,
    required: false,
    source: HeaderSource::Caller,
};

/// The list field of a route's request that holds at most `limit` items, and the list field of
/// its reply that answers them in order. A client splits a longer list into calls of at most
/// `limit` items and joins the reply lists in order. Each call commits on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BatchLimit {
    pub field: &'static str,
    pub reply_field: &'static str,
    pub limit: usize,
    /// The name of the limit constant in [`crate::limits`].
    pub constant: &'static str,
    /// An integer field of the reply that counts the items; a client adds the parts.
    pub sum_field: Option<&'static str>,
}

/// One success response of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteResponse {
    /// HTTP status, as OpenAPI spells it.
    pub status: &'static str,
    /// Schema name of the body.
    pub schema: &'static str,
}

/// The facts of one route as data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteInfo {
    pub method: Method,
    pub path: &'static str,
    pub surface: Surface,
    pub operation_id: &'static str,
    /// One line on what the route does.
    pub summary: &'static str,
    pub body: Body,
    /// Schema name of the request type; empty for [`Body::None`].
    pub request: &'static str,
    /// Schema name of the success reply type.
    pub reply: &'static str,
    /// Every success response. Every error, at every status, is an `ErrorEnvelope`.
    pub responses: &'static [RouteResponse],
    /// Every request header this route reads, `X-LastDB-Client` first.
    pub headers: &'static [RouteHeader],
    /// The list limit of the request, when it carries one list of items.
    pub batch: Option<BatchLimit>,
}

/// Query parameters of `GET /api/schemas`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ListSchemasQuery {
    /// Include every definition field of each schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_full: Option<bool>,
    /// Include definition_id and field_keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_definition_ids: Option<bool>,
    /// Include the stored definition the definition id hashes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_definitions: Option<bool>,
}

/// Query parameters of `GET /api/backup/snapshot`. Name nonce or reclaim.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BackupSnapshotQuery {
    /// Database selector; omitted: the default database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
    /// Snapshot request nonce.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub nonce: Option<String>,
    /// Sweep request nonce.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub reclaim: Option<String>,
}

/// Query parameters of `GET /api/db/delete-ledger`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeleteLedgerQuery {
    /// Most entries to return. Default and cap 10000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
}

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
    ($field:literal => $reply:literal max $limit:ident $(sum $sum:literal)?) => {
        Some(BatchLimit {
            field: $field,
            reply_field: $reply,
            limit: $limit,
            constant: stringify!($limit),
            sum_field: route_batch!(@sum $($sum)?),
        })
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
        $marker:ident: $surface:ident $method:ident $path:literal, $id:literal,
        $body:ident($req:ident) => $reply:ident $([$($status:literal $ok:ident),+])?,
        headers [$($header:expr),*],
        $(batch $bfield:literal => $breply:literal max $blimit:ident $(sum $bsum:literal)?,)?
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
                    batch: route_batch!($($bfield => $breply max $blimit $(sum $bsum)?)?),
                };
                type Request = $req;
                type Reply = $reply;
            }
        )+

        /// Every route of both sockets: the 6 app routes first, then the 49 owner routes.
        pub const ROUTES: &[RouteInfo] = &[$(<$marker as Route>::INFO),+];

        /// Register the request and response schemas of every route of `surface`.
        #[cfg(feature = "schema")]
        pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator, surface: Surface) {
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
        pub(crate) fn query_schema(operation_id: &str) -> Option<schemars::Schema> {
            $( route_query_schema!(operation_id, $id, $body, $req); )+
            None
        }
    };
}

use crate::app_bind::{AppBindExtensionReply, AppBindExtensionRequest};
use crate::changes::{ChangesReply, ChangesRequest};
use crate::databases_reply::{
    DatabasesDatabaseReply, DatabasesListReply, DatabasesReply, DatabasesShareLinkReply,
    DatabasesStatusReply,
};
use crate::databases_req::DatabasesRequest;
use crate::mailbox::{MailboxReply, MailboxRequest};
use crate::owner::{
    AppBindReply, AppBindRequest, AppDeclareSchemaReply, AppDeclareSchemaRequest, AppRegisterReply,
    AppRegisterRequest, AppUnregisterReply, AppUnregisterRequest, BootIdentityReply,
    DropSchemaReply, DropSchemaRequest, HealthOkReply, PrepareStopCancelReply, PrepareStopReply,
    PrepareStopRequest, SeedSystemSchemaReply, SeedSystemSchemaRequest,
};
use crate::owner_admin::{
    AdminShedReply, BackupSnapshotGetReply, BackupSnapshotPostReply, BackupSnapshotRequest,
    CloudWakeReply, DatabaseWriteStatusRequest, DbAlternateIndexReply, DbAlternateIndexRequest,
    DbCleanupReply, DbCleanupRequest, DbDeleteLedgerReply, DbFlushReply, DbNativeStatusReply,
    DbNativeStatusRequest, DbSchemaRetentionReply, DbSchemaRetentionRequest, DbSchemasReply,
    StatusReply,
};
use crate::read::{ReadReply, ReadRequest};
use crate::sdk_routes::{
    AcceptDatabaseLinkRequest, AutoIdentityReply, CliOpsJson, CreateDatabaseRequest,
    SchemaDetailReply, SchemasListReply, VersionReply,
};
use crate::write::{WritePending, WriteReply, WriteRequest, WriteResult};

routes! {
    // App routes.
    ReadRoute: App Post "/v1/read", "read",
        Json(ReadRequest) => ReadReply,
        headers [APP_HEADER],
        batch "reads" => "results" max READS_PER_REQUEST,
        "Read records or keys. Each item returns its own result or its own error.";
    WriteRoute: App Post "/v1/write", "write",
        Json(WriteRequest) => WriteReply ["200" WriteResult, "202" WritePending],
        headers [APP_HEADER, IDEMPOTENCY_HEADER],
        batch "mutations" => "revisions" max MAX_MUTATIONS sum "written",
        "Apply conditional mutations (200, applied), or propose one (202, pending).";
    AppBindRoute: App Post "/v1/x/app_bind", "appBind",
        Json(AppBindExtensionRequest) => AppBindExtensionReply,
        headers [APP_HEADER, CONSUMER_PID_HEADER],
        "Bind a capability socket for an already-registered app. Requires the app_bind extension.";
    ChangesRoute: App Post "/v1/x/changes", "changes",
        Json(ChangesRequest) => ChangesReply,
        headers [APP_HEADER],
        "Read the numbered list of changed record keys.";
    DatabasesRoute: App Post "/v1/x/databases", "databases",
        Json(DatabasesRequest) => DatabasesReply,
        headers [APP_HEADER, IDEMPOTENCY_HEADER],
        "Database administration and schema metadata, one action per call.";
    MailboxRoute: App Post "/v1/x/mailbox", "mailbox",
        Json(MailboxRequest) => MailboxReply,
        headers [APP_HEADER],
        "App-scoped signatures, sealed opaque objects and mailbox transport. Requires the mailbox extension.";

    // Owner routes: node.
    HealthRoute: Owner Get "/health", "health",
        None(NoRequest) => HealthOkReply,
        headers [],
        "Liveness and protocol capabilities probe.";
    VersionRoute: Owner Get "/api/version", "version",
        None(NoRequest) => VersionReply,
        headers [],
        "Protocol version, build, capabilities, and extensions.";
    AppsBindRoute: Owner Post "/api/apps/bind", "appsBind",
        Json(AppBindRequest) => AppBindReply,
        headers [CONSUMER_PID_HEADER, LAUNCHER_DIR_HEADER, REGISTER_ONLY_HEADER],
        "Bind an installed app socket to a target database.";
    AppsRegisterRoute: Owner Post "/api/apps/register", "appsRegister",
        Json(AppRegisterRequest) => AppRegisterReply,
        headers [],
        "Register an installed app grant.";
    AppsUnregisterRoute: Owner Post "/api/apps/unregister", "appsUnregister",
        Json(AppUnregisterRequest) => AppUnregisterReply,
        headers [],
        "Remove an installed app grant.";
    StatusRoute: Owner Get "/api/status", "status",
        None(NoRequest) => StatusReply,
        headers [],
        "Node build, worker pools, cloud sync, spool, commit log, and databases.";
    OpsRoute: Owner Get "/api/ops", "ops",
        None(NoRequest) => CliOpsJson,
        headers [],
        "Live request, schema, and write-phase counters.";
    CloudWakeRoute: Owner Post "/api/cloud/wake", "cloudWake",
        None(NoRequest) => CloudWakeReply,
        headers [],
        "Wake the background relay sync loop.";
    BackupSnapshotStatusRoute: Owner Get "/api/backup/snapshot", "backupSnapshotStatus",
        Query(BackupSnapshotQuery) => BackupSnapshotGetReply,
        headers [],
        "Poll a requested snapshot or reclaim sweep.";
    BackupSnapshotRequestRoute: Owner Post "/api/backup/snapshot", "backupSnapshotRequest",
        Json(BackupSnapshotRequest) => BackupSnapshotPostReply,
        headers [],
        "Request a snapshot or relay blob reclaim sweep.";
    SystemAutoIdentityRoute: Owner Get "/api/system/auto-identity", "systemAutoIdentity",
        None(NoRequest) => AutoIdentityReply,
        headers [],
        "Node public key and user hash.";
    SystemBootIdentityRoute: Owner Get "/api/system/boot-identity", "systemBootIdentity",
        None(NoRequest) => BootIdentityReply,
        headers [],
        "Daemon process id, boot timestamp, and build.";
    SystemPrepareStopRoute: Owner Post "/api/system/prepare-stop", "systemPrepareStop",
        OptionalJson(PrepareStopRequest) => PrepareStopReply,
        headers [],
        "Hold new writes and flush the spool to the relay before a daemon stop.";
    SystemPrepareStopCancelRoute: Owner Post "/api/system/prepare-stop/cancel", "systemPrepareStopCancel",
        None(NoRequest) => PrepareStopCancelReply,
        headers [],
        "Cancel an active prepare-stop write hold.";

    // Owner routes: databases.
    DatabasesListRoute: Owner Get "/api/databases", "databasesList",
        None(NoRequest) => DatabasesListReply,
        headers [],
        "List registered databases on this node.";
    DatabasesCreateRoute: Owner Post "/api/databases", "databasesCreate",
        Json(CreateDatabaseRequest) => DatabasesDatabaseReply,
        headers [IDEMPOTENCY_HEADER],
        "Create or join an owned database.";
    DatabasesAcceptRoute: Owner Post "/api/databases/accept", "databasesAccept",
        Json(AcceptDatabaseLinkRequest) => DatabasesDatabaseReply,
        headers [],
        "Accept a share link and register the database.";
    DatabaseWriteStatusRoute: Owner Post "/api/databases/{database}/write/status", "databaseWriteStatus",
        Json(DatabaseWriteStatusRequest) => DatabasesStatusReply,
        headers [],
        "Poll the decision status of a pending write proposal.";
    DatabaseShareLinkRoute: Owner Post "/api/databases/{database}/share/link", "databaseShareLink",
        None(NoRequest) => DatabasesShareLinkReply,
        headers [],
        "Mint a share link for a database.";

    // Owner routes: the default database.
    ListSchemasRoute: Owner Get "/api/schemas", "listSchemas",
        Query(ListSchemasQuery) => SchemasListReply,
        headers [],
        "List loaded schemas.";
    GetSchemaRoute: Owner Get "/api/schema/{name}", "getSchema",
        None(NoRequest) => SchemaDetailReply,
        headers [],
        "Read one schema and its alternate-key fill states.";
    AppsDeclareSchemaRoute: Owner Post "/api/apps/declare-schema", "appsDeclareSchema",
        Json(AppDeclareSchemaRequest) => AppDeclareSchemaReply,
        headers [APP_HEADER],
        "Declare an app-owned schema.";
    SeedSystemSchemaRoute: Owner Post "/api/schemas/seed-system", "seedSystemSchema",
        Json(SeedSystemSchemaRequest) => SeedSystemSchemaReply,
        headers [],
        "Seed a system schema.";
    DropSchemaRoute: Owner Post "/api/schemas/drop", "dropSchema",
        Json(DropSchemaRequest) => DropSchemaReply,
        headers [],
        "Drop a schema or all schemas owned by an app.";
    AdminShedRoute: Owner Post "/api/admin/shed", "adminShed",
        None(NoRequest) => AdminShedReply,
        headers [],
        "Run immediate retention shedding.";
    DbSchemasRoute: Owner Get "/api/db/schemas", "dbSchemas",
        None(NoRequest) => DbSchemasReply,
        headers [],
        "Report physical schema storage statistics.";
    DbFlushRoute: Owner Post "/api/db/flush", "dbFlush",
        None(NoRequest) => DbFlushReply,
        headers [],
        "Flush pending native storage writes to disk.";
    DbCleanupStatusRoute: Owner Get "/api/db/cleanup", "dbCleanupStatus",
        None(NoRequest) => DbCleanupReply,
        headers [],
        "Read native disk cleanup status.";
    DbCleanupRequestRoute: Owner Post "/api/db/cleanup", "dbCleanupRequest",
        OptionalJson(DbCleanupRequest) => DbCleanupReply,
        headers [],
        "Trigger native disk cleanup.";
    DbNativeStatusGetRoute: Owner Get "/api/db/native-status", "dbNativeStatusGet",
        None(NoRequest) => DbNativeStatusReply,
        headers [],
        "Read native disk pack status.";
    DbNativeStatusPostRoute: Owner Post "/api/db/native-status", "dbNativeStatusPost",
        OptionalJson(DbNativeStatusRequest) => DbNativeStatusReply,
        headers [],
        "Read native disk pack status with optional timing diagnostics.";
    DbDeleteLedgerRoute: Owner Get "/api/db/delete-ledger", "dbDeleteLedger",
        Query(DeleteLedgerQuery) => DbDeleteLedgerReply,
        headers [],
        "List recent record delete tombstones.";
    DbSchemaRetentionRoute: Owner Post "/api/db/schema-retention", "dbSchemaRetention",
        Json(DbSchemaRetentionRequest) => DbSchemaRetentionReply,
        headers [],
        "Inspect or update schema TTL retention policy.";
    DbAlternateIndexRoute: Owner Post "/api/db/alternate-index", "dbAlternateIndex",
        Json(DbAlternateIndexRequest) => DbAlternateIndexReply,
        headers [],
        "Check or rebuild alternate-key rows.";

    // Owner routes: one named database.
    DatabaseListSchemasRoute: Owner Get "/api/databases/{database}/schemas", "databaseListSchemas",
        Query(ListSchemasQuery) => SchemasListReply,
        headers [],
        "List loaded schemas.";
    DatabaseGetSchemaRoute: Owner Get "/api/databases/{database}/schema/{name}", "databaseGetSchema",
        None(NoRequest) => SchemaDetailReply,
        headers [],
        "Read one schema and its alternate-key fill states.";
    DatabaseAppsDeclareSchemaRoute: Owner Post "/api/databases/{database}/apps/declare-schema", "databaseAppsDeclareSchema",
        Json(AppDeclareSchemaRequest) => AppDeclareSchemaReply,
        headers [APP_HEADER],
        "Declare an app-owned schema.";
    DatabaseSeedSystemSchemaRoute: Owner Post "/api/databases/{database}/schemas/seed-system", "databaseSeedSystemSchema",
        Json(SeedSystemSchemaRequest) => SeedSystemSchemaReply,
        headers [],
        "Seed a system schema.";
    DatabaseDropSchemaRoute: Owner Post "/api/databases/{database}/schemas/drop", "databaseDropSchema",
        Json(DropSchemaRequest) => DropSchemaReply,
        headers [],
        "Drop a schema or all schemas owned by an app.";
    DatabaseAdminShedRoute: Owner Post "/api/databases/{database}/admin/shed", "databaseAdminShed",
        None(NoRequest) => AdminShedReply,
        headers [],
        "Run immediate retention shedding.";
    DatabaseDbSchemasRoute: Owner Get "/api/databases/{database}/db/schemas", "databaseDbSchemas",
        None(NoRequest) => DbSchemasReply,
        headers [],
        "Report physical schema storage statistics.";
    DatabaseDbFlushRoute: Owner Post "/api/databases/{database}/db/flush", "databaseDbFlush",
        None(NoRequest) => DbFlushReply,
        headers [],
        "Flush pending native storage writes to disk.";
    DatabaseDbCleanupStatusRoute: Owner Get "/api/databases/{database}/db/cleanup", "databaseDbCleanupStatus",
        None(NoRequest) => DbCleanupReply,
        headers [],
        "Read native disk cleanup status.";
    DatabaseDbCleanupRequestRoute: Owner Post "/api/databases/{database}/db/cleanup", "databaseDbCleanupRequest",
        OptionalJson(DbCleanupRequest) => DbCleanupReply,
        headers [],
        "Trigger native disk cleanup.";
    DatabaseDbNativeStatusGetRoute: Owner Get "/api/databases/{database}/db/native-status", "databaseDbNativeStatusGet",
        None(NoRequest) => DbNativeStatusReply,
        headers [],
        "Read native disk pack status.";
    DatabaseDbNativeStatusPostRoute: Owner Post "/api/databases/{database}/db/native-status", "databaseDbNativeStatusPost",
        OptionalJson(DbNativeStatusRequest) => DbNativeStatusReply,
        headers [],
        "Read native disk pack status with optional timing diagnostics.";
    DatabaseDbDeleteLedgerRoute: Owner Get "/api/databases/{database}/db/delete-ledger", "databaseDbDeleteLedger",
        Query(DeleteLedgerQuery) => DbDeleteLedgerReply,
        headers [],
        "List recent record delete tombstones.";
    DatabaseDbSchemaRetentionRoute: Owner Post "/api/databases/{database}/db/schema-retention", "databaseDbSchemaRetention",
        Json(DbSchemaRetentionRequest) => DbSchemaRetentionReply,
        headers [],
        "Inspect or update schema TTL retention policy.";
    DatabaseDbAlternateIndexRoute: Owner Post "/api/databases/{database}/db/alternate-index", "databaseDbAlternateIndex",
        Json(DbAlternateIndexRequest) => DbAlternateIndexReply,
        headers [],
        "Check or rebuild alternate-key rows.";
}
