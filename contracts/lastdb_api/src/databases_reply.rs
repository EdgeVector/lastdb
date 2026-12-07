//! Canonical `POST /v1/x/databases` reply DTOs.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[cfg(feature = "schema")]
use crate::tags::NullablePublishStatus;
use crate::tags::{AnyRole, ConstTrue, DeclareResolution, PublishOutcome, PublishStatus, Role};
#[cfg(feature = "schema")]
use crate::types::Nullable;

#[cfg(feature = "schema")]
struct PositiveInt;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for PositiveInt {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PositiveInt".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "integer", "minimum": 1 })
    }
}

#[cfg(feature = "schema")]
struct AnyObject;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for AnyObject {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AnyObject".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "object", "additionalProperties": true })
    }
}

/// The last relay upload attempt for one received database. It is kept in memory and is absent again after a restart. at is RFC 3339 UTC with second precision. outcome is confirmed when the relay accepted the append batch, refused on HTTP 401 or 403, or unconfirmed otherwise. status is the HTTP status when the relay answered, no_credentials when the node had no usable cloud credentials, or null when the attempt failed before a status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabasesPublishAttempt {
    pub at: String,
    pub outcome: PublishOutcome,
    #[cfg_attr(feature = "schema", schemars(with = "NullablePublishStatus"))]
    pub status: Option<PublishStatus>,
}

/// How many proposals of this member the relay has not acknowledged, and the last relay append attempt. pending is null until a path in this process reads the replica. Owned databases omit this object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabasesPublish {
    /// Proposals in the replica's spool past the relay's acknowledgement. Null until this process has read the replica, including after a restart. Zero when the registration is not a signed log.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub pending: Option<u64>,
    /// Null until a publish attempt, and null again after a restart.
    #[serde(rename = "lastAttempt")]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Nullable<DatabasesPublishAttempt>")
    )]
    pub last_attempt: Option<DatabasesPublishAttempt>,
}

/// What the admission function lets this node's key do in a database now, from the birth and the grants the database holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabasesMay {
    pub read: bool,
    pub write: bool,
    pub propose: bool,
    pub attach_files: bool,
    pub grant: bool,
    pub snapshot: bool,
    pub cleanup: bool,
}

/// One database from list, create, or accept. The row says what this node's key may do in the database, not what kind of database it is. may is absent while the store of the database is not open. role is the role the birth and the grants give this node's key, when they give one. publish is the state of this node's own uploads to a database it registered from a link.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesListItem {
    /// 64 lowercase hex database identifier.
    pub id: String,
    /// Human-readable database name, or null when unnamed.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub name: Option<String>,
    /// Lifecycle state (`"ready"` or `"restoring"`).
    pub state: String,
    /// 64 lowercase hex publisher node key on received databases; omitted on owned databases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub publisher: Option<String>,
    /// True for the one database a call reaches when it names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub default: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesMay"))]
    pub may: Option<DatabasesMay>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Role"))]
    pub role: Option<Role>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesPublish"))]
    pub publish: Option<DatabasesPublish>,
    #[serde(flatten)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesListReply {
    pub ok: bool,
    pub user_hash: String,
    pub databases: Vec<DatabasesListItem>,
    /// This node's public share contact (populated on `POST /v1/x/databases` `action = "list"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub contact: Option<String>,
    /// 64 lowercase hex public Ed25519 node identity key matching `contact`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub recipient_public_key: Option<String>,
}

/// create and accept. database is the owner row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesDatabaseReply {
    pub ok: bool,
    pub user_hash: String,
    pub database: DatabasesListItem,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesSchemasReply {
    pub ok: bool,
    pub user_hash: String,
    #[cfg_attr(feature = "schema", schemars(with = "Vec<AnyObject>"))]
    pub schemas: Vec<Map<String, Value>>,
    pub count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub counts_included: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub full_included: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub identity_algo_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub newer_identity_algo_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<String>"))]
    pub newer_identity_algo_schemas: Option<Vec<String>>,
}

/// The owner declare-schema envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesDeclareReply {
    pub ok: bool,
    pub user_hash: String,
    pub schema_name: String,
    pub definition_id: String,
    pub resolution: DeclareResolution,
}

/// grant and remove_member. entryHash and writerSeq name the signed entry on this node's publisher stream. The grant fields carry the names of the request and of the signed entry: until_ms is the grant end, period_ms the time from signing to that end, and renew_until_ms the renew-until when the grant has one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesGrantReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    /// 64 lowercase hex characters.
    #[serde(rename = "entryHash")]
    pub entry_hash: String,
    #[serde(rename = "writerSeq")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub writer_seq: u64,
    pub role: Role,
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub until_ms: u64,
    pub period_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub renew_until_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabasesGrantMember {
    /// 64 lowercase hex characters.
    #[serde(rename = "nodeKey")]
    pub node_key: String,
    pub role: Role,
    /// The latest end among this member's grants of this role or stronger.
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub until_ms: u64,
    /// The grant period of this member's newest grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub period_ms: Option<u64>,
    /// Renew-until of this member's newest grant. At or before now: the member is being removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub renew_until_ms: Option<u64>,
}

/// The folded grants: each member with its strongest role in force now. Members whose grants have all ended, and never-granted keys, are absent. any is present only while public read is in force. entryHash and writerSeq name the latest signed grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesGrantsReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub members: Vec<DatabasesGrantMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "AnyRole"))]
    pub any: Option<AnyRole>,
    /// The latest end of the public read grants; present with any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub any_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub any_period_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub any_renew_until_ms: Option<u64>,
    #[serde(rename = "entryHash", default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub entry_hash: Option<String>,
    #[serde(rename = "writerSeq", default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub writer_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabasesHead {
    #[serde(rename = "deviceId")]
    pub device_id: String,
    #[serde(rename = "writerSeq")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub writer_seq: u64,
    #[serde(rename = "entryHash")]
    pub entry_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesHeadsReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub heads: Vec<DatabasesHead>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesRelaysReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub urls: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesBootstrapRelayReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub url: String,
}

/// The owner open-material envelope. link is one opaque token People can wrap as a consent code, not a URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesShareLinkReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    pub link: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesStatusReply {
    pub ok: ConstTrue,
    pub mutation_id: String,
    pub status: String,
}

/// An exact local grant is pending or published. Published means the relay acknowledged this device's stream through that entry, and that acknowledgement is durable locally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct DatabasesPublicationReply {
    pub ok: bool,
    pub user_hash: String,
    #[serde(rename = "databaseId")]
    pub database_id: String,
    #[serde(rename = "entryHash")]
    pub entry_hash: String,
    #[serde(rename = "writerSeq")]
    pub writer_seq: u64,
    pub status: String,
}

/// Success JSON for an action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum DatabasesReply {
    List(DatabasesListReply),
    Database(DatabasesDatabaseReply),
    Schemas(DatabasesSchemasReply),
    Declare(DatabasesDeclareReply),
    Grant(DatabasesGrantReply),
    Grants(DatabasesGrantsReply),
    Heads(DatabasesHeadsReply),
    Relays(DatabasesRelaysReply),
    BootstrapRelay(DatabasesBootstrapRelayReply),
    ShareLink(DatabasesShareLinkReply),
    Status(DatabasesStatusReply),
    Publication(DatabasesPublicationReply),
}
