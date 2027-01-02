//! The LastDB wire format.
//!
//! This crate is the only definition of the LastDB wire format: every route of the app
//! socket and the owner socket, every request and reply body, the one error envelope, the
//! app manifest, and the environment the launcher gives an app.
//!
//! - Every server handler, the CLI and both SDKs use these types. There are no shadow
//!   types: a component that needs a body shape imports it from here, and does not
//!   restate it with its own struct or with `serde_json::Value`.
//! - A request object is closed (`deny_unknown_fields`): the node refuses a member it does not
//!   know. Every other object (a reply, a CLI output, the app manifest, a type both a request
//!   and a reply carry) is open: a reader ignores a member it does not know, and a reply enum
//!   reads a value it does not know as `Unknown` (`x-lastdb-open` in OpenAPI). An `Unknown` in a
//!   request is refused like a bad value. So a newer node may add a member or a value to a
//!   reply, and an older app still reads it.
//! - Every type is `#[non_exhaustive]` outside this workspace, so a new member or variant is a
//!   minor release of this crate. A client builds a request with its `new` constructor and sets
//!   the optional members on the value. The unpublished crates of the workspace that answer
//!   with these types turn that off with the `exhaustive` feature.
//! - [`route::ROUTES`] lists every route. Each route is a marker type that implements
//!   [`Route`] with its method, path, request type and reply type.
//! - Any change to a type here changes the generated OpenAPI documents. A change to something
//!   that exists in the owner document bumps [`API_VERSION`], and one in the app document bumps
//!   [`APP_API_VERSION`]; an addition does not. There is no supported range and no
//!   compatibility shape. The SDK packages and this crate carry their own semver: a contract
//!   version rise is a new major, any other contract change a new minor (`scripts/ci/sdk_release.py`).
//!
//! The crate is pure data and pure validation: no filesystem, network, clock, randomness
//! or runtime dependencies. Feature `schema` adds the JsonSchema derives. The unpublished
//! `lastdb_api_openapi` crate emits the app and owner OpenAPI snapshots from those types.

mod absent;
mod constructors;
/// The short path the contract types name in `deserialize_with`: see [`absent::present`].
pub(crate) use absent::present as some;
pub mod access;
pub mod app_bind;
pub mod behaviors;
pub mod changes;
pub mod cli;
pub mod databases_reply;
pub mod databases_req;
pub mod error;
pub mod error_detail;
pub mod grantee;
pub mod limits;
mod literal_tag;
pub mod local;
pub mod mailbox;
pub mod owner;
pub mod owner_admin;
pub mod owner_db;
pub mod owner_status;
pub mod range;
pub mod read;
mod reply_variants;
pub mod route;
pub mod schema_def;
pub mod schema_parts;
pub mod sdk_routes;
pub mod tags;
pub mod transfers;
pub mod types;
pub mod unions;
pub mod version;
pub mod write;

pub use access::{
    AllSchemas, DefinitionMap, ListingAccess, ListingSchemaSide, ManifestAccess, ManifestNameList,
    ManifestSchemaSide,
};
pub use app_bind::{AppBindExtensionReply, AppBindExtensionRequest};
pub use behaviors::{AppBehavior, APP_BEHAVIORS};
pub use changes::{ChangeEntry, ChangesReply, ChangesRequest};
pub use databases_reply::{
    DatabaseRowState, DatabasesBootstrapRelayReply, DatabasesDatabaseReply, DatabasesGrantMember,
    DatabasesGrantReply, DatabasesGrantsReply, DatabasesHead, DatabasesHeadsReply,
    DatabasesListItem, DatabasesListReply, DatabasesMay, DatabasesPublish, DatabasesPublishAttempt,
    DatabasesRelaysReply, DatabasesReply, DatabasesShareLinkReply, DatabasesStatusReply,
    DatabasesSyncNotice, GrantPublicationState, PendingWriteState,
};
pub use databases_req::{
    DatabasesAcceptLinkRequest, DatabasesBootstrapRelayRequest, DatabasesCreateRequest,
    DatabasesDeclareRequest, DatabasesGrantRequest, DatabasesGrantsRequest, DatabasesHeadsRequest,
    DatabasesListRequest, DatabasesPublicationStatusRequest, DatabasesRelaysRequest,
    DatabasesRemoveMemberRequest, DatabasesRequest, DatabasesRetention, DatabasesSchemasRequest,
    DatabasesShareLinkRequest, DatabasesWriteStatusRequest, IntentCatalogSync,
    DATABASES_ACTION_REPLIES,
};
pub use error::{
    CasConflictDetail, EnvelopeKindError, Error, ErrorCode, ErrorDetail, ErrorEnvelope,
    ErrorReason, FieldValueTooLargeDetail, StorageFullDetail, UnknownFieldsDetail,
};
pub use error::{RETRY_ATTEMPTS, RETRY_FIRST_DELAY_MS, RETRY_MAX_WAIT_MS};
pub use grantee::GranteeSelector;
pub use limits::sockets::{SocketRule, SOCKET_RULE};
pub use local::{
    AppAudience, AppInstall, AppManifest, AppMetadata, AppRun, AppSkill, BackgroundCommand,
    InstallLink, InstallStep, LaunchEnvironment,
};
pub use mailbox::{
    MailboxEnvironment, MailboxFetchReply, MailboxFetchRequest, MailboxHeader,
    MailboxIdentityReply, MailboxIdentityRequest, MailboxKind, MailboxOpenReply,
    MailboxOpenRequest, MailboxRegisterVoucherReply, MailboxRegisterVoucherRequest, MailboxReply,
    MailboxRequest, MailboxSealReply, MailboxSealRequest, MailboxSignReply, MailboxSignRequest,
    MailboxUploadReply, MailboxUploadRequest, MailboxVerifyReply, MailboxVerifyRequest,
    MAILBOX_ACTION_REPLIES,
};
pub use owner::{
    AppBindReply, AppBindRequest, AppDeclareSchemaReply, AppDeclareSchemaRequest,
    AppRegisterAccess, AppRegisterNameList, AppRegisterReply, AppRegisterRequest,
    AppUnregisterReply, AppUnregisterRequest, BootReply, DropSchemaByName, DropSchemaReply,
    DropSchemaRequest, DropSchemasOfApp, HealthOkReply, PrepareStopCancelReply, PrepareStopReply,
    PrepareStopRequest, SeedSystemSchemaReply, SeedSystemSchemaRequest,
};
pub use owner_admin::{
    AdminShedReply, AlternateIndexBody, BackupSnapshotGetReply, BackupSnapshotPostReply,
    BackupSnapshotRequest, BuildInfo, CloudWakeReply, DatabaseScopeRequest, DbAlternateKeysAction,
    DbAlternateKeysReply, DbAlternateKeysRequest, DbCleanupReply, DbCleanupRequest,
    DbDeleteLedgerReply, DbFlushReply, DbSchemaRetentionAction, DbSchemaRetentionPartitionsReply,
    DbSchemaRetentionPolicyReply, DbSchemaRetentionReply, DbSchemaRetentionRequest, DbSchemasReply,
    DbStorageReply, DbStorageRequest, DeleteLedgerBody, NodeStatusBody, ShedOutcome,
    StatusDatabasesSummary, StatusReply,
};
pub use owner_db::{
    BackupReport, BackupSnapshotReport, BackupSweepReport, DbAlternateKeysSchema,
    DbAlternateKeysWork, DbAlternateKeysWorkPhase, DbCasDeleteRecovery, DbCasDeleteRecoveryOutcome,
    DbCleanupBoundary, DbCleanupHome, DbCleanupPhase, DbCleanupStatus, DbCoreWarmBytes,
    DbDeleteLedgerEntry, DbLogicalInventory, DbNativeDisk, DbNativeFlush, DbRetentionPolicy,
    DbRetentionSource, DbRunHomeDiagnostics, DbSchemaStorage, DbSchemaStorageReport,
    DbStorageDiagnostics,
};
pub use owner_status::{
    ClosedDatabaseState, StatusBlockedUpload, StatusCatchUp, StatusCatchUpPhase,
    StatusClosedDatabaseRow, StatusCloudSync, StatusCloudSyncDatabase, StatusCloudUsage,
    StatusCommitLog, StatusDatabaseRow, StatusDownloadSync, StatusNeedsUpgrade,
    StatusOpenDatabaseRow, StatusSnapshot, StatusSnapshotState, StatusSpool, StatusStreamVersions,
    StatusSweep, StatusUdsPool, StatusUnavailableDatabase, StatusUploadSync, StatusVersions,
};
pub use range::{
    Range, RangeAll, RangeBounds, RangeFieldFrom, RangeFieldPrefix, RangeFieldUntil, RangeKindAll,
    RangeKindBounds, RangeKindFieldFrom, RangeKindFieldPrefix, RangeKindFieldUntil,
    RangeKindPrefix, RangeKindSorted, RangePrefix, RangeSorted,
};
pub use read::{
    FileInfo, InlineFileInfo, ReadByKey, ReadByRange, ReadItem, ReadKeyList, ReadKeysPage,
    ReadKindKey, ReadKindKeyList, ReadKindRange, ReadRecordsPage, ReadReply, ReadRequest,
    ReadResult, Record, ResultKindKeys, ResultKindRecords,
};
pub use route::{
    BackupSnapshotQuery, Body, DatabaseScopeQuery, DeleteLedgerQuery, ListSchemasQuery, Method,
    NoRequest, Route, RouteInfo, RouteResponse, Surface, ROUTES,
};
pub use route::{BatchLimit, HeaderSource, RouteHeader};
pub use schema_def::{
    AlternateKeyFill, AppDeclareRetention, AppDeclareRetentionApplied,
    AppDeclareRetentionStillRunning, DatabasesSchema, DeclaredField, RetentionChange,
    RetentionStatus, SchemaAlternateKeyMark, SchemaAlternateKeyState, SchemaDefinition,
    SchemaFieldKey, SchemaFieldOrder, SchemaFieldValueType, SchemaListRow, SchemaOrderBy,
    SchemaOrderPart, SchemaOrderedField, SchemaRecordKeyDefinition, SchemaRecordKeyKind,
    SchemaRecordKeys, SchemaState, SchemaWithState,
};
pub use sdk_routes::{
    AcceptDatabaseLinkRequest, CliOpsCommitLog, CliOpsJson, CliOpsSinceJson, CliOpsWindow,
    CliStatusJson, CliWarmSet, CreateDatabaseRequest, IdentityReply, OpsCallRow, OpsReadPhases,
    OpsReadTiming, OpsSchemaRow, OpsWritePhaseRow, OpsWritePhases, SchemaDetailReply,
    SchemasListReply, VersionReply,
};
pub use tags::{
    AnyRole, ConstFalse, ConstTrue, DeclareResolution, EmptyObject, OnlyFalse, OnlyTrue,
    PublishFailure, PublishOutcome, PublishStatus, Role,
};
pub use transfers::{
    FileTransferProgress, TransferDirection, TransferState, TransfersProgressReply,
    TransfersProgressRequest,
};
pub use types::{
    AnyJson, DatabaseName, DatabaseSelector, FieldValues, Key, KeyInput, OrderValue, SchemaName,
};
pub use unions::ActionRequest;
pub use version::{
    AppFeaturesReply, AppVersionReply, Extension, API_VERSION, APP_API_VERSION, APP_PREFIX,
    EXTENSIONS, OWNER_PREFIX,
};
pub use write::{
    FileLink, FilePatch, WriteCreate, WriteDelete, WriteItem, WritePending, WriteReplace,
    WriteReply, WriteRequest, WriteResult,
};

/// An action name, its request schema and its reply schema.
pub type ActionRow = (&'static str, &'static str, &'static str);

/// Shared by app feature discovery and the OpenAPI generator.
#[must_use]
pub fn action_table(operation_id: &str) -> Option<&'static [ActionRow]> {
    match operation_id {
        "databases" => Some(DATABASES_ACTION_REPLIES),
        "mailbox" => Some(MAILBOX_ACTION_REPLIES),
        _ => None,
    }
}

/// The `kind` member of a JSON object, when it is a string.
pub(crate) fn kind_of(value: &serde_json::Value) -> Option<&str> {
    value.get("kind")?.as_str()
}
