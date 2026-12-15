//! Every route of the app socket and the owner socket, as types.
//!
//! [`Route`] ties each operation to its request and reply. [`ROUTES`] supplies the generator.

use crate::limits::{MAX_MUTATIONS, READS_PER_REQUEST};
use crate::{app_path, owner_path};

#[macro_use]
mod macros;
mod aliases;
mod headers;
mod item;
mod queries;
mod transport;

pub use aliases::{alias_form, resolve_alias, RouteAlias, ROUTE_ALIASES};
pub use headers::{
    HeaderSource, RouteHeader, APP_HEADER, CLIENT_HEADER, CONSUMER_PID_HEADER, IDEMPOTENCY_HEADER,
    LAUNCHER_DIR_HEADER, REGISTER_ONLY_HEADER,
};
pub use item::ItemResult;
pub use queries::{BackupSnapshotQuery, DeleteLedgerQuery, ListSchemasQuery};
pub use transport::{Body, Method, Surface};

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

    /// Decode a success in the context of its original request.
    fn decode_for(
        _request: &Self::Request,
        status: u16,
        payload: &[u8],
    ) -> Option<serde_json::Result<Self::Reply>>
    where
        Self::Reply: serde::de::DeserializeOwned,
    {
        Self::decode_success(status, payload)
    }

    /// Decode the body type declared for this status. None means no such success.
    fn decode_success(status: u16, payload: &[u8]) -> Option<serde_json::Result<Self::Reply>>
    where
        Self::Reply: serde::de::DeserializeOwned,
    {
        let [response] = Self::INFO.responses else {
            return None;
        };
        (response.status.parse::<u16>().ok() == Some(status))
            .then(|| serde_json::from_slice(payload))
    }
}

/// The list field of a route's request that holds at most `limit` items, and the list field of
/// its reply that answers them in order. When [`Self::split`] is true a client splits a longer
/// list into calls of at most `limit` items and joins the reply lists in order; each call commits
/// on its own. When it is false a client refuses a longer list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BatchLimit {
    pub field: &'static str,
    pub reply_field: &'static str,
    pub limit: usize,
    /// The name of the limit constant in [`crate::limits`].
    pub constant: &'static str,
    /// An integer field of the reply that counts the items; a client adds the parts.
    pub sum_field: Option<&'static str>,
    /// A client sends a longer list in parts and joins the replies (`max` in the route table).
    /// When false (`whole`), a client refuses a longer list before it sends anything: the list
    /// is one atomic request, as a write is.
    pub split: bool,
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
    /// A client sends again only the items of the [`Self::batch`] list whose result is a
    /// refusal with a retryable code, with the request retry policy, and puts the new results in
    /// their places (`x-lastdb-item-retry`). Set only on idempotent routes whose reply items
    /// implement [`ItemResult`].
    pub item_retry: bool,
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
    AppRegisterRequest, AppUnregisterReply, AppUnregisterRequest, BootReply, DropSchemaReply,
    DropSchemaRequest, HealthOkReply, PrepareStopCancelReply, PrepareStopReply, PrepareStopRequest,
    SeedSystemSchemaReply, SeedSystemSchemaRequest,
};
use crate::owner_admin::{
    AdminShedReply, BackupSnapshotGetReply, BackupSnapshotPostReply, BackupSnapshotRequest,
    CloudWakeReply, DatabaseWriteStatusRequest, DbAlternateKeysReply, DbAlternateKeysRequest,
    DbCleanupReply, DbCleanupRequest, DbDeleteLedgerReply, DbFlushReply, DbSchemaRetentionReply,
    DbSchemaRetentionRequest, DbSchemasReply, DbStorageReply, DbStorageRequest, StatusReply,
};
use crate::read::{ReadReply, ReadRequest};
use crate::sdk_routes::{
    AcceptDatabaseLinkRequest, CliOpsJson, CreateDatabaseRequest, IdentityReply, SchemaDetailReply,
    SchemasListReply, VersionReply,
};
use crate::version::{AppFeaturesReply, AppVersionReply};
use crate::write::{WritePending, WriteReply, WriteRequest, WriteResult};

database_routes! {
    {
    // App routes.
    ReadRoute: App Post app_path!("/read"), "read",
        Json(ReadRequest) => ReadReply,
        headers [APP_HEADER],
        batch "reads" => "results" max READS_PER_REQUEST,
        retry items,
        "Read records or keys. Each item returns its own result or its own error.";
    WriteRoute: App Post app_path!("/write"), "write",
        Json(WriteRequest) => WriteReply ["200" WriteResult, "202" WritePending],
        headers [APP_HEADER, IDEMPOTENCY_HEADER],
        batch "mutations" => "revisions" whole MAX_MUTATIONS sum "written",
        "Apply conditional mutations (200, applied), or propose one (202, pending).";
    AppBindRoute: App Post app_path!("/x/app_bind"), "appBind",
        Json(AppBindExtensionRequest) => AppBindExtensionReply,
        headers [APP_HEADER, CONSUMER_PID_HEADER],
        "Bind a capability socket for an already-registered app. Requires the app_bind extension.";
    ChangesRoute: App Post app_path!("/x/changes"), "changes",
        Json(ChangesRequest) => ChangesReply,
        headers [APP_HEADER],
        "Read the numbered list of changed record keys.";
    DatabasesRoute: App Post app_path!("/x/databases"), "databases",
        Json(DatabasesRequest) => DatabasesReply,
        headers [APP_HEADER, IDEMPOTENCY_HEADER],
        action decode_reply,
        "Database administration and schema metadata, one action per call.";
    MailboxRoute: App Post app_path!("/x/mailbox"), "mailbox",
        Json(MailboxRequest) => MailboxReply,
        headers [APP_HEADER],
        action decode_reply,
        "App-scoped signatures, sealed opaque objects and mailbox transport. Requires the mailbox extension.";
    AppFeaturesRoute: App Get app_path!("/features"), "appFeatures",
        None(NoRequest) => AppFeaturesReply,
        headers [APP_HEADER],
        "List app operation IDs supported by this node. Ignore unfamiliar IDs.";
    AppVersionRoute: App Get app_path!("/version"), "appVersion",
        None(NoRequest) => AppVersionReply,
        headers [APP_HEADER],
        "The app API version, the node key, the build and the extensions.";

    // Owner routes: node.
    HealthRoute: Owner Get owner_path!("/health"), "health",
        None(NoRequest) => HealthOkReply,
        headers [],
        "Liveness and protocol version probe.";
    VersionRoute: Owner Get owner_path!("/version"), "version",
        None(NoRequest) => VersionReply,
        headers [],
        "Protocol version, build, and extensions.";
    AppsBindRoute: Owner Post owner_path!("/apps/bind"), "appsBind",
        Json(AppBindRequest) => AppBindReply,
        headers [CONSUMER_PID_HEADER, LAUNCHER_DIR_HEADER, REGISTER_ONLY_HEADER],
        "Bind an installed app socket to a target database.";
    AppsRegisterRoute: Owner Post owner_path!("/apps/register"), "appsRegister",
        Json(AppRegisterRequest) => AppRegisterReply,
        headers [],
        "Register an installed app grant.";
    AppsUnregisterRoute: Owner Post owner_path!("/apps/unregister"), "appsUnregister",
        Json(AppUnregisterRequest) => AppUnregisterReply,
        headers [],
        "Remove an installed app grant.";
    StatusRoute: Owner Get owner_path!("/status"), "status",
        None(NoRequest) => StatusReply,
        headers [],
        "Node build, worker pools, cloud sync, spool, commit log, and databases.";
    OpsRoute: Owner Get owner_path!("/ops"), "ops",
        None(NoRequest) => CliOpsJson,
        headers [],
        "Live request, schema, and write-phase counters.";
    CloudWakeRoute: Owner Post owner_path!("/cloud/wake"), "cloudWake",
        None(NoRequest) => CloudWakeReply,
        headers [],
        "Wake the background relay sync loop.";
    BackupSnapshotStatusRoute: Owner Get owner_path!("/backup/snapshot"), "backupSnapshotStatus",
        Query(BackupSnapshotQuery) => BackupSnapshotGetReply,
        headers [],
        "Poll a requested snapshot or sweep.";
    BackupSnapshotRequestRoute: Owner Post owner_path!("/backup/snapshot"), "backupSnapshotRequest",
        Json(BackupSnapshotRequest) => BackupSnapshotPostReply,
        headers [],
        "Request a snapshot or sweep.";
    SystemIdentityRoute: Owner Get owner_path!("/system/identity"), "systemIdentity",
        None(NoRequest) => IdentityReply,
        headers [],
        "Node public key and user hash.";
    SystemBootRoute: Owner Get owner_path!("/system/boot"), "systemBoot",
        None(NoRequest) => BootReply,
        headers [],
        "Daemon process id, boot timestamp, and build.";
    SystemPrepareStopRoute: Owner Post owner_path!("/system/prepare-stop"), "systemPrepareStop",
        OptionalJson(PrepareStopRequest) => PrepareStopReply,
        headers [],
        "Hold new writes and flush the spool to the relay before a daemon stop.";
    SystemPrepareStopCancelRoute: Owner Post owner_path!("/system/prepare-stop/cancel"), "systemPrepareStopCancel",
        None(NoRequest) => PrepareStopCancelReply,
        headers [],
        "Cancel an active prepare-stop write hold.";

    // Owner routes: databases.
    DatabasesListRoute: Owner Get owner_path!("/databases"), "databasesList",
        None(NoRequest) => DatabasesListReply,
        headers [],
        "List registered databases on this node.";
    DatabasesCreateRoute: Owner Post owner_path!("/databases"), "databasesCreate",
        Json(CreateDatabaseRequest) => DatabasesDatabaseReply,
        headers [IDEMPOTENCY_HEADER],
        "Create or join an owned database.";
    DatabasesAcceptRoute: Owner Post owner_path!("/databases/accept"), "databasesAccept",
        Json(AcceptDatabaseLinkRequest) => DatabasesDatabaseReply,
        headers [],
        "Accept a share link and register the database.";
    DatabaseWriteStatusRoute: Owner Post owner_path!("/databases/{database}/write/status"), "databaseWriteStatus",
        Json(DatabaseWriteStatusRequest) => DatabasesStatusReply,
        headers [],
        "Poll the decision status of a pending write proposal.";
    DatabaseShareLinkRoute: Owner Post owner_path!("/databases/{database}/share/link"), "databaseShareLink",
        None(NoRequest) => DatabasesShareLinkReply,
        headers [],
        "Mint a share link for a database.";

    }
    // The same operation on the default database and on a named database.
    ListSchemasRoute, DatabaseListSchemasRoute: Get "/schemas", "listSchemas", "databaseListSchemas",
        Query(ListSchemasQuery) => SchemasListReply,
        headers [],
        "List loaded schemas.";
    GetSchemaRoute, DatabaseGetSchemaRoute: Get "/schema/{name}", "getSchema", "databaseGetSchema",
        None(NoRequest) => SchemaDetailReply,
        headers [],
        "Read one schema and its alternate-key fill states.";
    AppsDeclareSchemaRoute, DatabaseAppsDeclareSchemaRoute: Post "/apps/declare-schema", "appsDeclareSchema", "databaseAppsDeclareSchema",
        Json(AppDeclareSchemaRequest) => AppDeclareSchemaReply,
        headers [APP_HEADER],
        "Declare an app-owned schema.";
    SeedSystemSchemaRoute, DatabaseSeedSystemSchemaRoute: Post "/schemas/seed-system", "seedSystemSchema", "databaseSeedSystemSchema",
        Json(SeedSystemSchemaRequest) => SeedSystemSchemaReply,
        headers [],
        "Seed a system schema.";
    DropSchemaRoute, DatabaseDropSchemaRoute: Post "/schemas/drop", "dropSchema", "databaseDropSchema",
        Json(DropSchemaRequest) => DropSchemaReply,
        headers [],
        "Drop a schema or all schemas owned by an app.";
    AdminShedRoute, DatabaseAdminShedRoute: Post "/admin/shed", "adminShed", "databaseAdminShed",
        None(NoRequest) => AdminShedReply,
        headers [],
        "Run immediate retention shedding.";
    DbSchemasRoute, DatabaseDbSchemasRoute: Get "/db/schemas", "dbSchemas", "databaseDbSchemas",
        None(NoRequest) => DbSchemasReply,
        headers [],
        "Report physical schema storage statistics.";
    DbFlushRoute, DatabaseDbFlushRoute: Post "/db/flush", "dbFlush", "databaseDbFlush",
        None(NoRequest) => DbFlushReply,
        headers [],
        "Flush pending native storage writes to disk.";
    DbCleanupStatusRoute, DatabaseDbCleanupStatusRoute: Get "/db/cleanup", "dbCleanupStatus", "databaseDbCleanupStatus",
        None(NoRequest) => DbCleanupReply,
        headers [],
        "Read native disk cleanup status.";
    DbCleanupRequestRoute, DatabaseDbCleanupRequestRoute: Post "/db/cleanup", "dbCleanupRequest", "databaseDbCleanupRequest",
        OptionalJson(DbCleanupRequest) => DbCleanupReply,
        headers [],
        "Trigger native disk cleanup.";
    DbStorageGetRoute, DatabaseDbStorageGetRoute: Get "/db/storage", "dbStorageGet", "databaseDbStorageGet",
        None(NoRequest) => DbStorageReply,
        headers [],
        "Read native disk pack status.";
    DbStoragePostRoute, DatabaseDbStoragePostRoute: Post "/db/storage", "dbStoragePost", "databaseDbStoragePost",
        OptionalJson(DbStorageRequest) => DbStorageReply,
        headers [],
        "Read native disk pack status with optional timing diagnostics.";
    DbDeleteLedgerRoute, DatabaseDbDeleteLedgerRoute: Get "/db/delete-ledger", "dbDeleteLedger", "databaseDbDeleteLedger",
        Query(DeleteLedgerQuery) => DbDeleteLedgerReply,
        headers [],
        "List recent record delete tombstones.";
    DbSchemaRetentionRoute, DatabaseDbSchemaRetentionRoute: Post "/db/schema-retention", "dbSchemaRetention", "databaseDbSchemaRetention",
        Json(DbSchemaRetentionRequest) => DbSchemaRetentionReply,
        headers [],
        "Inspect or update schema TTL retention policy.";
    DbAlternateKeysRoute, DatabaseDbAlternateKeysRoute: Post "/db/alternate-keys", "dbAlternateKeys", "databaseDbAlternateKeys",
        Json(DbAlternateKeysRequest) => DbAlternateKeysReply,
        headers [],
        "Check or rebuild alternate-key rows.";
}
