//! `POST /app/v6/x/databases` requests (all 14 actions) and the reply type of each action.

use serde::{Deserialize, Serialize};

use crate::databases_reply::{
    DatabasesBootstrapRelayReply, DatabasesDatabaseReply, DatabasesGrantReply,
    DatabasesGrantsReply, DatabasesHeadsReply, DatabasesListReply, DatabasesRelaysReply,
    DatabasesReply, DatabasesShareLinkReply, DatabasesStatusReply,
};
use crate::define_literal_tag;
use crate::grantee::GranteeSelector;
use crate::owner::AppDeclareSchemaReply;
use crate::schema_def::DatabasesSchema;
use crate::sdk_routes::SchemasListReply;
use crate::tags::Role;
use crate::types::DatabaseSelector;
use crate::unions::action_contract;

define_literal_tag!(const IntentCatalogSync = "catalog_sync");

#[cfg(feature = "schema")]
struct PositiveMs;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for PositiveMs {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PositiveMs".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "integer", "minimum": 1 })
    }
}

#[cfg(feature = "schema")]
struct GrantPeriodMs;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for GrantPeriodMs {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "GrantPeriodMs".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "integer",
            "minimum": crate::limits::MIN_GRANT_PERIOD_MS,
            "maximum": crate::limits::MAX_GRANT_PERIOD_MS
        })
    }
}

/// ttl_days or ttl_ms (whole seconds, in milliseconds), not both. It sits beside schema, not inside it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesRetention {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub ttl_days: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub ttl_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub confirm_expire_existing: Option<bool>,
}

/// List the databases of this node: the default database, owned databases and received databases.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesListRequest {
    pub action: ActionList,
}

/// POST /api/v2/databases. Every database is made the same way. A present Idempotency-Key header is forwarded as a retry key of 1 to 128 visible ASCII bytes: the node derives the database id and its birth from its node seed and the key, so a retry returns the same database. Read the id from the reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesCreateRequest {
    pub action: ActionCreate,
    pub name: String,
    /// A 64-character lowercase hex database id. Join a database another device of this owner created. Takes no Idempotency-Key. The device takes the birth from the relay; until it arrives a write or schema declaration answers 503 creation_pending with Retry-After.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    #[serde(deserialize_with = "crate::some")]
    pub database: Option<String>,
}

/// POST /api/v2/databases/accept. Registers open material as a received signed_log database. This action has no database field. The token is opaque, not a URL. An app may carry it inside its own message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesAcceptLinkRequest {
    pub action: ActionAccept,
    /// Opaque share link token (`lastdb-read-v2.`).
    pub link: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub name: Option<String>,
}

/// List the schemas of a database. The reply is the GET /api/v2/schemas reply.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesSchemasRequest {
    pub action: ActionSchemas,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_full: Option<bool>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_definition_ids: Option<bool>,
}

/// On the app socket app_id is optional. A present string is passed to the owner handler as the schema namespace. Omit it and app_id is the calling app. On the owner socket app_id is required. The databases extension is the permission for declare_schema. The read list and the write list are not consulted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesDeclareRequest {
    pub action: ActionDeclareSchema,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
    pub schema: DatabasesSchema,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "IntentCatalogSync"))]
    pub intent: Option<IntentCatalogSync>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabasesRetention"))]
    pub retention: Option<DatabasesRetention>,
    /// Schema namespace. On the app socket, omit it to use the calling app id. On the owner socket it is required.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub app_id: Option<String>,
}

/// Append a publisher-signed grant entry for a member key or for any (public read, which only read can be). Every grant has a grant end (until_ms), at most one grant period (period_ms, default 24 hours) ahead; without until_ms it is one period after the entry is signed. With renew_until_ms, owner devices renew the grant one period at a time while renew-until is ahead; a renewal copies the newest grant's role, so a weaker role applies from the next period. Grants only add: the grantee holds the strongest role among its grants in force. Removing a member is remove_member. There is no revoke. The entry is accepted on this node, appended to the signed log, and sync is woken. No cloud account is 409 no_cloud_account and is final. Connected but the signed entry could not be confirmed is 503 share_configuration_unconfirmed with the message signed grant was not confirmed. Before the first snapshot is published, the call is 503 busy with Retry-After and signs nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesGrantRequest {
    pub action: ActionGrant,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
    /// 64 lowercase hex characters (a node key), or any.
    pub grantee: GranteeSelector,
    pub role: Role,
    /// The grant end, in milliseconds since the epoch (exclusive). In the future and at most one period ahead. Default: one period after the entry is signed.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveMs"))]
    pub until_ms: Option<u64>,
    /// The grant period: a default of this call, not a field of the signed grant, which carries its end (until_ms) only. It sets the end when until_ms is omitted, and it is the most that until_ms may be ahead. Default 86400000 (24 hours).
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "GrantPeriodMs"))]
    pub period_ms: Option<u64>,
    /// Renew-until, in the future: owner devices renew the grant while it is ahead. Not enforced; only until_ms counts.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositiveMs"))]
    pub renew_until_ms: Option<u64>,
}

/// Removing a member: a grant that copies the grantee's newest grant with renew-until now. Renewal stops, and access ends at the current grant end, at most one period away. 404 when the grantee holds no grant. The reply is DatabasesGrantReply. Before the first snapshot is published, the call is 503 busy with Retry-After and signs nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesRemoveMemberRequest {
    pub action: ActionRemoveMember,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
    /// 64 lowercase hex characters (a node key), or any.
    pub grantee: GranteeSelector,
}

/// Read the folded grants. No cloud account is 409 no_cloud_account and is final. Connected but the signed entry could not be confirmed is 503 share_configuration_unconfirmed with the message signed grant was not confirmed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesGrantsRequest {
    pub action: ActionGrants,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
}

/// Read the publisher-signed stream tips this node holds. No cloud account is 409 no_cloud_account and is final. Connected but the signed entry could not be confirmed is 503 share_configuration_unconfirmed with the message signed grant was not confirmed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesHeadsRequest {
    pub action: ActionHeads,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
}

/// Read the relay URLs of the latest publisher-signed relays entry. No cloud account is 409 no_cloud_account and is final. Connected but the signed entry could not be confirmed is 503 share_configuration_unconfirmed with the message signed grant was not confirmed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesRelaysRequest {
    pub action: ActionRelays,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
}

/// Return the first signed relay URL. 404 when no relays entry is held. No cloud account is 409 no_cloud_account and is final. Connected but the signed entry could not be confirmed is 503 share_configuration_unconfirmed with the message signed grant was not confirmed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesBootstrapRelayRequest {
    pub action: ActionBootstrapRelay,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
}

/// POST /api/v2/databases/{id}/share/link. Mint local open material from saved credentials and the home identity. Empty owner body. Does not call LastDB Cloud blob/bytes or share members. No cloud account is 409 no_cloud_account. Saved credentials that cannot be verified is 503 busy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesShareLinkRequest {
    pub action: ActionShareLink,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
}

/// POST /api/v2/databases/{id}/write/status. What became of a write that waits for a node that may decide it, on any database of the node: pending, published, not_accepted, or unknown when this node signed no pending write under that id. A write the node applied itself does not wait and is unknown here. Omit database to ask the default database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesWriteStatusRequest {
    pub action: ActionWriteStatus,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
    /// The mutation_id of the pending answer: a non-nil lowercase UUID.
    pub mutation_id: String,
}

/// Exact publication state of a grant this device authored, from its durable upload acknowledgement. Unknown hashes, another device's grant, or a different sequence are refused. Before the first snapshot is published, the call is 503 busy with Retry-After.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesPublicationStatusRequest {
    pub action: ActionPublicationStatus,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseSelector"))]
    pub database: Option<DatabaseSelector>,
    pub entry_id: String,
    pub seq: u64,
}

action_contract! {
    request {
        /// One action, selected by action. A field from another action is invalid_request.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum DatabasesRequest by "action" {
            List(DatabasesListRequest) = ActionList("list") => DatabasesListReply as List,
            Create(DatabasesCreateRequest) = ActionCreate("create") => DatabasesDatabaseReply as Database,
            Accept(DatabasesAcceptLinkRequest) = ActionAccept("accept") => DatabasesDatabaseReply as Database,
            Schemas(DatabasesSchemasRequest) = ActionSchemas("schemas") => SchemasListReply as Schemas,
            DeclareSchema(DatabasesDeclareRequest) = ActionDeclareSchema("declare_schema") => AppDeclareSchemaReply as Declare,
            Grant(DatabasesGrantRequest) = ActionGrant("grant") => DatabasesGrantReply as Grant,
            RemoveMember(DatabasesRemoveMemberRequest) = ActionRemoveMember("remove_member") => DatabasesGrantReply as Grant,
            Grants(DatabasesGrantsRequest) = ActionGrants("grants") => DatabasesGrantsReply as Grants,
            Heads(DatabasesHeadsRequest) = ActionHeads("heads") => DatabasesHeadsReply as Heads,
            Relays(DatabasesRelaysRequest) = ActionRelays("relays") => DatabasesRelaysReply as Relays,
            BootstrapRelay(DatabasesBootstrapRelayRequest) = ActionBootstrapRelay("bootstrap_relay") => DatabasesBootstrapRelayReply as BootstrapRelay,
            ShareLink(DatabasesShareLinkRequest) = ActionShareLink("share_link") => DatabasesShareLinkReply as ShareLink,
            WriteStatus(DatabasesWriteStatusRequest) = ActionWriteStatus("write_status") => DatabasesStatusReply as Status,
            PublicationStatus(DatabasesPublicationStatusRequest) = ActionPublicationStatus("publication_status") => DatabasesGrantReply as Grant,
        }
    }
    /// `(action, request schema name, reply schema name)` for every databases action.
    pub const DATABASES_ACTION_REPLIES -> DatabasesReply;
}
