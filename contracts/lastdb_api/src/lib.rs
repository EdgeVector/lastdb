//! Canonical LastDB Unix-socket API contract.
//!
//! This crate is pure data and pure validation: no filesystem, network, clock,
//! randomness, or runtime dependencies. `lastdb_node` binds its Unix-socket handlers
//! to these types and constants, and the `lastdb-api-openapi` binary (feature `schema`)
//! emits `contracts/snapshots/lastdb-app-api.openapi.json`.

pub mod access;
pub mod app_bind;
pub mod behaviors;
pub mod changes;
pub mod databases_reply;
pub mod databases_req;
pub mod error;
pub mod limits;
pub mod mailbox;
#[cfg(feature = "schema")]
pub mod openapi;
pub mod owner;
pub mod owner_admin;
pub mod range;
pub mod read;
pub mod sdk_routes;
pub mod tags;
pub mod types;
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
    DatabasesBootstrapRelayReply, DatabasesDatabaseReply, DatabasesDeclareReply,
    DatabasesGrantMember, DatabasesGrantReply, DatabasesGrantsReply, DatabasesHead,
    DatabasesHeadsReply, DatabasesListItem, DatabasesListReply, DatabasesMay, DatabasesPublish,
    DatabasesPublishAttempt, DatabasesRelaysReply, DatabasesReply, DatabasesSchemasReply,
    DatabasesShareLinkReply, DatabasesStatusReply,
};
pub use databases_req::{
    DatabasesAcceptLinkRequest, DatabasesBootstrapRelayRequest, DatabasesCreateRequest,
    DatabasesDeclareRequest, DatabasesGrantRequest, DatabasesGrantsRequest, DatabasesHeadsRequest,
    DatabasesListRequest, DatabasesPublicationStatusRequest, DatabasesRelaysRequest,
    DatabasesRemoveMemberRequest, DatabasesRequest, DatabasesRetention, DatabasesSchema,
    DatabasesSchemasRequest, DatabasesShareLinkRequest, DatabasesWriteStatusRequest,
};
pub use error::{normalize_status, Error, ErrorCode, ErrorEnvelope, ErrorReason};
pub use mailbox::{MailboxReply, MailboxRequest};
pub use owner::{
    AppBindReply, AppBindRequest, AppDeclareSchemaReply, AppDeclareSchemaRequest,
    AppRegisterAccess, AppRegisterNameList, AppRegisterReply, AppRegisterRequest,
    AppUnregisterReply, AppUnregisterRequest, BootIdentityReply, DropSchemaReply,
    DropSchemaRequest, HealthErrorReply, HealthOkReply, PrepareStopCancelReply, PrepareStopReply,
    PrepareStopRequest, SeedSystemSchemaReply, SeedSystemSchemaRequest,
};
pub use owner_admin::{
    AdminShedReply, AlternateIndexBody, BackupSnapshotGetReply, BackupSnapshotPostReply,
    BackupSnapshotRequest, BuildInfo, CloudWakeReply, DatabaseWriteStatusRequest,
    DbAlternateIndexReply, DbAlternateIndexRequest, DbCleanupReply, DbCleanupRequest,
    DbDeleteLedgerReply, DbFlushReply, DbNativeStatusReply, DbNativeStatusRequest,
    DbSchemaRetentionPartitionsReply, DbSchemaRetentionPolicyReply, DbSchemaRetentionReply,
    DbSchemaRetentionRequest, DbSchemasReply, DeleteLedgerBody, EnvelopeOkReply, NodeStatusBody,
    ShedOutcome, StatusDatabasesSummary, StatusReply,
};
pub use range::{
    Range, RangeAll, RangeBounds, RangeFieldFrom, RangeFieldPrefix, RangeFieldUntil, RangePrefix,
    RangeSorted, RawRangeSelector,
};
pub use read::{
    FileInfo, InlineFileInfo, ReadByKey, ReadByRange, ReadItem, ReadKeyList, ReadKeysPage,
    ReadRecordsPage, ReadReply, ReadRequest, ReadResult, ReadWithoutKey, Record,
};
pub use sdk_routes::{
    AcceptDatabaseLinkRequest, AutoIdentityReply, CliOpsJson, CliOpsSinceJson, CliStatusJson,
    CreateDatabaseRequest, OpsCallRow, OpsSchemaRow, OpsWritePhaseRow, OpsWritePhases,
    SchemaDetailReply, SchemasListReply, VersionReply,
};
pub use tags::{AnyRole, DeclareResolution, PublishOutcome, PublishStatus, Role};
pub use types::{
    DatabaseName, DatabaseSelector, FieldValues, Key, KeyInput, OrderValue, SchemaName,
};
pub use write::{
    FileLink, FilePatch, WriteCreate, WriteDelete, WriteItem, WriteOp, WritePending, WriteReplace,
    WriteRequest, WriteResult,
};
