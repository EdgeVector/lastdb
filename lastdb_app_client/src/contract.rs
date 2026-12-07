// GENERATED from contracts/snapshots/lastdb-app-api.openapi.json by scripts/lints/app_client_types.py. Do not edit.
// Regenerate: python3 scripts/lints/app_client_types.py --write
// lint:file-size-ok generated from contracts/snapshots/lastdb-app-api.openapi.json; mirrors databases & limits contract

//! Generated App API constants, error codes, and `POST /v1/x/databases` wire types.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// `x-lastdb-limits.changes_kept`.
pub const APP_API_CHANGES_KEPT: u64 = 250_000;
/// `x-lastdb-limits.changes_page_cap`.
pub const APP_API_CHANGES_PAGE_CAP: usize = 500;
/// `x-lastdb-limits.changes_page_default`.
pub const APP_API_CHANGES_PAGE_DEFAULT: usize = 500;
/// `x-lastdb-limits.manifest_access_entries`.
pub const APP_API_MANIFEST_ACCESS_ENTRIES: usize = 256;
/// `x-lastdb-limits.mutations_per_request`.
pub const APP_API_MUTATIONS_PER_REQUEST: usize = 1024;
/// `x-lastdb-limits.read_page_cap`.
pub const APP_API_READ_PAGE_CAP: usize = 1000;
/// `x-lastdb-limits.read_page_default`.
pub const APP_API_READ_PAGE_DEFAULT: usize = 100;
/// `x-lastdb-limits.reads_per_request`.
pub const APP_API_READS_PER_REQUEST: usize = 64;
/// `x-lastdb-app-socket-max-body-bytes`.
pub const APP_API_MAX_BODY_BYTES: usize = 8_388_608;

/// All stable `Error.code` values defined by the App API contract.
pub const APP_API_ERROR_CODES: [&str; 14] = [
    "invalid_request",
    "permission_denied",
    "not_found",
    "conflict",
    "no_cloud_account",
    "too_large",
    "busy",
    "upgrading",
    "birth_pending",
    "key_filling",
    "schema_absent",
    "not_record_creator",
    "expected_state_mismatch",
    "internal",
];
/// App API error code `"invalid_request"`.
pub const ERR_INVALID_REQUEST: &str = "invalid_request";
/// App API error code `"permission_denied"`.
pub const ERR_PERMISSION_DENIED: &str = "permission_denied";
/// App API error code `"not_found"`.
pub const ERR_NOT_FOUND: &str = "not_found";
/// App API error code `"conflict"`.
pub const ERR_CONFLICT: &str = "conflict";
/// App API error code `"no_cloud_account"`.
pub const ERR_NO_CLOUD_ACCOUNT: &str = "no_cloud_account";
/// App API error code `"too_large"`.
pub const ERR_TOO_LARGE: &str = "too_large";
/// App API error code `"busy"`.
pub const ERR_BUSY: &str = "busy";
/// App API error code `"upgrading"`.
pub const ERR_UPGRADING: &str = "upgrading";
/// App API error code `"birth_pending"`.
pub const ERR_BIRTH_PENDING: &str = "birth_pending";
/// App API error code `"key_filling"`.
pub const ERR_KEY_FILLING: &str = "key_filling";
/// App API error code `"schema_absent"`.
pub const ERR_SCHEMA_ABSENT: &str = "schema_absent";
/// App API error code `"not_record_creator"`.
pub const ERR_NOT_RECORD_CREATOR: &str = "not_record_creator";
/// App API error code `"expected_state_mismatch"`.
pub const ERR_EXPECTED_STATE_MISMATCH: &str = "expected_state_mismatch";
/// App API error code `"internal"`.
pub const ERR_INTERNAL: &str = "internal";

/// All stable `Error.reason` values defined by the App API contract.
pub const APP_API_ERROR_REASONS: [&str; 3] = ["exists", "absent", "revision"];

/// Grant role in a shared database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Read,
    Submit,
    Write,
}

/// Open-link role (`"read"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnyRole {
    Read,
}

/// Schema declaration outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeclareResolution {
    Register,
    Reuse,
}

/// Outcome of the latest publish attempt to a shared database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishOutcome {
    Confirmed,
    Refused,
    Unconfirmed,
}

/// `DatabasesGrantMember` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesGrantMember {
    #[serde(rename = "nodeKey")]
    pub node_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_until_ms: Option<u64>,
    pub role: Role,
    pub until_ms: u64,
}

/// `DatabasesHead` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesHead {
    #[serde(rename = "deviceId")]
    pub device_id: String,
    #[serde(rename = "entryHash")]
    pub entry_hash: String,
    #[serde(rename = "writerSeq")]
    pub writer_seq: u64,
}

/// `DatabasesMay` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesMay {
    pub attach_files: bool,
    pub cleanup: bool,
    pub grant: bool,
    pub propose: bool,
    pub read: bool,
    pub snapshot: bool,
    pub write: bool,
}

/// `DatabasesPublishAttempt` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatabasesPublishAttempt {
    pub at: String,
    pub outcome: PublishOutcome,
    pub status: Value,
}

/// `DatabasesRetention` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesRetention {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_expire_existing: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_days: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
}

/// `DatabasesSchema` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesSchema {
    pub name: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesPublish` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesPublish {
    #[serde(rename = "lastAttempt")]
    pub last_attempt: Option<DatabasesPublishAttempt>,
    pub pending: Option<u64>,
}

/// `DatabasesListItem` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesListItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<bool>,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub may: Option<DatabasesMay>,
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish: Option<DatabasesPublish>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<Role>,
    pub state: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesListRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesListRequest {}

/// `DatabasesCreateRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesCreateRequest {
    #[serde(
        rename = "databaseId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub database_id: Option<String>,
    pub name: String,
}

/// `DatabasesAcceptLinkRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesAcceptLinkRequest {
    pub link: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// `DatabasesSchemasRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesSchemasRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_definition_ids: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_full: Option<bool>,
}

/// `DatabasesDeclareRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesDeclareRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<DatabasesRetention>,
    pub schema: DatabasesSchema,
}

/// `DatabasesGrantRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesGrantRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    pub grantee: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_until_ms: Option<u64>,
    pub role: Role,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until_ms: Option<u64>,
}

/// `DatabasesRemoveMemberRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesRemoveMemberRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    pub grantee: String,
}

/// `DatabasesGrantsRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesGrantsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

/// `DatabasesHeadsRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesHeadsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

/// `DatabasesRelaysRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesRelaysRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

/// `DatabasesBootstrapRelayRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesBootstrapRelayRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

/// `DatabasesShareLinkRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesShareLinkRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

/// `DatabasesWriteStatusRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesWriteStatusRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    pub mutation_id: String,
}

/// `DatabasesPublicationStatusRequest` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabasesPublicationStatusRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    pub entry_hash: String,
    pub writer_seq: u64,
}

/// Tagged `POST /v1/x/databases` request union.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action")]
pub enum DatabasesRequest {
    #[serde(rename = "list")]
    List(DatabasesListRequest),
    #[serde(rename = "create")]
    Create(DatabasesCreateRequest),
    #[serde(rename = "accept")]
    Accept(DatabasesAcceptLinkRequest),
    #[serde(rename = "schemas")]
    Schemas(DatabasesSchemasRequest),
    #[serde(rename = "declare_schema")]
    DeclareSchema(DatabasesDeclareRequest),
    #[serde(rename = "grant")]
    Grant(DatabasesGrantRequest),
    #[serde(rename = "remove_member")]
    RemoveMember(DatabasesRemoveMemberRequest),
    #[serde(rename = "grants")]
    Grants(DatabasesGrantsRequest),
    #[serde(rename = "heads")]
    Heads(DatabasesHeadsRequest),
    #[serde(rename = "relays")]
    Relays(DatabasesRelaysRequest),
    #[serde(rename = "bootstrap_relay")]
    BootstrapRelay(DatabasesBootstrapRelayRequest),
    #[serde(rename = "share_link")]
    ShareLink(DatabasesShareLinkRequest),
    #[serde(rename = "write_status")]
    WriteStatus(DatabasesWriteStatusRequest),
    #[serde(rename = "publication_status")]
    PublicationStatus(DatabasesPublicationStatusRequest),
}

/// `DatabasesListReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesListReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contact: Option<String>,
    pub databases: Vec<DatabasesListItem>,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient_public_key: Option<String>,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesDatabaseReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesDatabaseReply {
    pub database: DatabasesListItem,
    pub ok: bool,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesSchemasReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesSchemasReply {
    pub count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counts_included: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_included: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_algo_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newer_identity_algo_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newer_identity_algo_schemas: Option<Vec<String>>,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<bool>,
    pub schemas: Vec<Map<String, Value>>,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesDeclareReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatabasesDeclareReply {
    pub definition_id: String,
    pub ok: bool,
    pub resolution: DeclareResolution,
    pub schema_name: String,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesGrantReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatabasesGrantReply {
    #[serde(rename = "databaseId")]
    pub database_id: String,
    #[serde(rename = "entryHash")]
    pub entry_hash: String,
    pub ok: bool,
    pub period_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_until_ms: Option<u64>,
    pub role: Role,
    pub until_ms: u64,
    pub user_hash: String,
    #[serde(rename = "writerSeq")]
    pub writer_seq: u64,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesGrantsReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesGrantsReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub any: Option<AnyRole>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub any_period_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub any_renew_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub any_until_ms: Option<u64>,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    #[serde(rename = "entryHash", default, skip_serializing_if = "Option::is_none")]
    pub entry_hash: Option<String>,
    pub members: Vec<DatabasesGrantMember>,
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "writerSeq", default, skip_serializing_if = "Option::is_none")]
    pub writer_seq: Option<u64>,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesHeadsReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesHeadsReply {
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub heads: Vec<DatabasesHead>,
    pub ok: bool,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesRelaysReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesRelaysReply {
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub ok: bool,
    pub urls: Vec<String>,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesBootstrapRelayReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesBootstrapRelayReply {
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub ok: bool,
    pub url: String,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesShareLinkReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesShareLinkReply {
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub link: String,
    pub ok: bool,
    pub user_hash: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesStatusReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesStatusReply {
    pub mutation_id: String,
    pub ok: bool,
    pub status: String,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}

/// `DatabasesPublicationReply` from `contracts/snapshots/lastdb-app-api.openapi.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DatabasesPublicationReply {
    #[serde(rename = "databaseId")]
    pub database_id: String,
    #[serde(rename = "entryHash")]
    pub entry_hash: String,
    pub ok: bool,
    pub status: String,
    pub user_hash: String,
    #[serde(rename = "writerSeq")]
    pub writer_seq: u64,
    #[serde(default, flatten)]
    pub extra: Map<String, Value>,
}
