//! Entry kinds, roles and the grantee of a grant.

use serde::{Deserialize, Serialize};

/// The kind of a typed entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EntryKind {
    /// First publisher-device chain entry.
    Birth,
    /// Record mutation (direct or proposal).
    Data,
    /// Grant of a role, optionally until a time. Grants only add.
    Grant,
    /// Publisher tip vector for hidden-entry detection.
    Heads,
    /// Publisher-signed name of a database snapshot and the stream positions it covers.
    Snapshot,
    /// A frame of a label this build does not know.
    NotUnderstood,
}

impl EntryKind {
    /// Publisher-only kinds (owner from birth may author).
    #[must_use]
    pub const fn is_publisher_kind(self) -> bool {
        matches!(
            self,
            Self::Birth | Self::Grant | Self::Heads | Self::Snapshot
        )
    }
}

/// Direct data (`log.data`) or a proposal (`log.proposal`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StreamKind {
    /// Applied content (publisher or granted write).
    Direct,
    /// Proposal; content only after publisher incorporation.
    Proposal,
}

/// Grant role (OpenAPI `GrantRole`), weakest first: the derived order is strength.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Read-only.
    Read,
    /// May submit proposals; the publisher accepts creates and changes to
    /// records the member created.
    Submit,
    /// May write direct entries and attach files under the publisher's grant.
    /// May finish uploading proposals already signed while holding submit.
    Write,
}

impl Role {
    /// Database grant name on the relay wire and in the grant index.
    #[must_use]
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Submit => "submit",
            Self::Write => "write",
        }
    }

    /// Parse a role stored in the relay grant index.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        [Self::Read, Self::Submit, Self::Write]
            .into_iter()
            .find(|role| role.wire() == name)
    }

    /// Wire `u8`: read=0, submit=1, write=2.
    #[must_use]
    pub const fn wire_byte(self) -> u8 {
        match self {
            Self::Read => 0,
            Self::Submit => 1,
            Self::Write => 2,
        }
    }
}

/// Grant grantee: public `any` or a specific node key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Grantee {
    /// Public-read grantee (wire string `"any"`).
    Any,
    /// Member node public key (hex).
    Member(super::ids::NodeKey),
}

impl Serialize for Grantee {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Any => s.serialize_str("any"),
            Self::Member(k) => s.serialize_str(&k.to_hex()),
        }
    }
}

impl<'de> Deserialize<'de> for Grantee {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s == "any" {
            return Ok(Self::Any);
        }
        super::ids::Hex32::from_hex(&s)
            .map(Self::Member)
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Grantee {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Grantee".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::Grantee").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^(any|[0-9a-f]{64})$",
            "description": "Public read (`any`) or a 64-character lowercase hex member node key."
        })
    }
}
