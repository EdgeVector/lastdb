//! Query parameter types of the routes whose body is [`super::Body::Query`].

use serde::{Deserialize, Serialize};

/// Query parameters of `GET /api/schemas`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ListSchemasQuery {
    /// Include every definition field of each schema.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_full: Option<bool>,
    /// Include definition_id and field_keys.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_definition_ids: Option<bool>,
    /// Include the stored definition the definition id hashes.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub include_definitions: Option<bool>,
}

/// Query parameters of `GET /api/backup/snapshot`. Name nonce or reclaim.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BackupSnapshotQuery {
    /// Database selector; omitted: the default database.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub database: Option<String>,
    /// Snapshot request nonce.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub nonce: Option<String>,
    /// Sweep request nonce.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub reclaim: Option<String>,
}

/// Query parameters of `GET /api/db/delete-ledger`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeleteLedgerQuery {
    /// Most entries to return. Default and cap 10000.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
}
