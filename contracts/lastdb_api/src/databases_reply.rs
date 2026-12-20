//! `POST /app/v6/x/databases` replies.

use serde::{Deserialize, Serialize};

use crate::owner::AppDeclareSchemaReply;
use crate::sdk_routes::SchemasListReply;
#[cfg(feature = "schema")]
use crate::tags::NullablePublishStatus;
use crate::tags::{AnyRole, PublishOutcome, PublishStatus, Role};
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

/// The last relay upload attempt for one received database. It is kept in memory and is absent again after a restart. at_ms is the attempt time in milliseconds since the Unix epoch. outcome is confirmed when the relay accepted the append batch, refused on HTTP 401 or 403, or unconfirmed otherwise. status is the HTTP status when the relay answered, no_credentials when the node had no usable cloud credentials, or null when the attempt failed before a status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesPublishAttempt {
    pub at_ms: u64,
    pub outcome: PublishOutcome,
    #[cfg_attr(feature = "schema", schemars(with = "NullablePublishStatus"))]
    pub status: Option<PublishStatus>,
}

/// How many proposals of this member the relay has not acknowledged, and the last relay append attempt. pending is null until a path in this process reads the replica. Owned databases omit this object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesPublish {
    /// Proposals in the replica's spool past the relay's acknowledgement. Null until this process has read the replica, including after a restart. Zero when the registration is not a signed log.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub pending: Option<u64>,
    /// Null until a publish attempt, and null again after a restart.
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Nullable<DatabasesPublishAttempt>")
    )]
    pub last_attempt: Option<DatabasesPublishAttempt>,
}

/// What the admission function lets this node's key do in a database now, from the birth and the grants the database holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesMay {
    pub read: bool,
    pub write: bool,
    pub propose: bool,
    pub attach_files: bool,
    pub grant: bool,
    pub snapshot: bool,
    pub cleanup: bool,
}

/// Lifecycle state of a database row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum DatabaseRowState {
    /// The store of the database is open.
    #[default]
    Ready,
    /// A received database waits for its birth or its snapshot.
    Restoring,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// Publication state of a grant this device authored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum GrantPublicationState {
    Pending,
    Published,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// What became of a write that waits for a node that may decide it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum PendingWriteState {
    Pending,
    Published,
    NotAccepted,
    /// This node signed no pending write under that id.
    #[serde(rename = "unknown")]
    NoSuchWrite,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing, rename = "__unknown")]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// One database from list, create, or accept. The row says what this node's key may do in the database, not what kind of database it is. may is absent while the store of the database is not open. role is the role the birth and the grants give this node's key, when they give one. publish is the state of this node's own uploads to a database it registered from a link.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesListItem {
    /// 64 lowercase hex database identifier.
    pub id: String,
    /// Human-readable database name, or null when unnamed.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub name: Option<String>,
    pub state: DatabaseRowState,
    /// 64 lowercase hex publisher node key on received databases; omitted on owned databases.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub owner: Option<String>,
    /// True for the one database a call reaches when it names none.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub default: Option<bool>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesMay"))]
    pub may: Option<DatabasesMay>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Role"))]
    pub role: Option<Role>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesPublish"))]
    pub publish: Option<DatabasesPublish>,
}

/// list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesListReply {
    pub databases: Vec<DatabasesListItem>,
    /// Always null. This action returns the whole list and accepts no cursor.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
    /// Omitted on bound sockets and when the node has no notice.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesSyncNotice"))]
    pub sync_notice: Option<DatabasesSyncNotice>,
}

/// Local cloud sync notice for an unbound database list. It contains no account identifiers or payment credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesSyncNotice {
    /// off, payment_failed, payment_required or unavailable. Ignore unknown values.
    pub state: String,
    /// Earliest eligibility for deletion after continuous nonpayment, in Unix milliseconds, when known.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub billing_after_ms: Option<u64>,
    /// Public billing hostname for this environment, without a path or credentials, when known.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub billing_host: Option<String>,
}

/// create and accept. database is the owner row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesDatabaseReply {
    pub database: DatabasesListItem,
}

/// A grant acknowledgement or publication status. entry_id and seq name the signed entry on this node's publisher stream. until_ms is the grant end, period_ms the time from signing to that end, and renew_until_ms the renew-until when the grant has one. status is present only for publication_status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesGrantReply {
    pub database: String,
    /// 64 lowercase hex characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("pattern" = crate::limits::HEX_64_PATTERN))
    )]
    pub entry_id: String,
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub seq: u64,
    pub role: Role,
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub until_ms: u64,
    pub period_ms: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub renew_until_ms: Option<u64>,
    /// Present only on publication_status: pending or published, from the durable relay acknowledgement of this exact grant.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "GrantPublicationState"))]
    pub status: Option<GrantPublicationState>,
}

/// One member of the folded grants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesGrantMember {
    /// 64 lowercase hex characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("pattern" = crate::limits::HEX_64_PATTERN))
    )]
    pub signer: String,
    pub role: Role,
    /// The latest end among this member's grants of this role or stronger.
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub until_ms: u64,
    /// The grant period of this member's newest grant.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub period_ms: Option<u64>,
    /// Renew-until of this member's newest grant. At or before now: the member is being removed.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub renew_until_ms: Option<u64>,
}

/// The folded grants: each member with its strongest role in force now. Members whose grants have all ended, and never-granted keys, are absent. any is present only while public read is in force. entry_id and seq name the latest signed grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesGrantsReply {
    pub database: String,
    pub members: Vec<DatabasesGrantMember>,
    /// Always null. This action returns the whole list and accepts no cursor.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "AnyRole"))]
    pub any: Option<AnyRole>,
    /// The latest end of the public read grants; present with any.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub any_until_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub any_period_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub any_renew_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    #[serde(deserialize_with = "crate::some")]
    pub entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    #[serde(deserialize_with = "crate::some")]
    pub seq: Option<u64>,
}

/// One publisher-signed stream tip.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesHead {
    pub stream: String,
    #[cfg_attr(feature = "schema", schemars(with = "PositiveInt"))]
    pub seq: u64,
    pub entry_id: String,
}

/// heads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesHeadsReply {
    pub database: String,
    pub heads: Vec<DatabasesHead>,
    /// Null for a complete list. Older nodes omit this field and also return every head.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::types::present"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<Option<String>>,
}

/// relays.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesRelaysReply {
    pub database: String,
    pub urls: Vec<String>,
    /// Always null. This action returns the whole list and accepts no cursor.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
}

/// bootstrap_relay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesBootstrapRelayReply {
    pub database: String,
    pub url: String,
}

/// The owner open-material envelope. link is one opaque token, not a URL. An app may carry it inside its own message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesShareLinkReply {
    pub database: String,
    pub link: String,
}

/// write_status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesStatusReply {
    pub mutation_id: String,
    pub status: PendingWriteState,
}

/// Success JSON of any action. A client parses the reply type of the action it sent
/// ([`crate::DATABASES_ACTION_REPLIES`]) rather than this union.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[allow(clippy::large_enum_variant)] // one reply per call; boxing only adds an allocation
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum DatabasesReply {
    List(DatabasesListReply),
    Database(DatabasesDatabaseReply),
    Schemas(SchemasListReply),
    Declare(AppDeclareSchemaReply),
    Grant(DatabasesGrantReply),
    Grants(DatabasesGrantsReply),
    Heads(DatabasesHeadsReply),
    Relays(DatabasesRelaysReply),
    BootstrapRelay(DatabasesBootstrapRelayReply),
    ShareLink(DatabasesShareLinkReply),
    Status(DatabasesStatusReply),
}
