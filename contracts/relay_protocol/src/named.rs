//! `database.named`: whether the caller is a named member of the database.
//!
//! A live room asks this instead of listing stream heads. The relay answers from
//! the grant index: the owner, or a key with a grant of its own in force. A caller
//! admitted only by the `any` grant is not named.

use serde::{Deserialize, Serialize};

/// `database.named` request. The signature covers this body and the route path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NamedMemberRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
}

/// `database.named` answer. `named` is true only for the owner or a grant of the caller's own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct NamedMemberAnswer {
    /// True when the caller is the owner or holds a grant of its own in force.
    pub named: bool,
}
