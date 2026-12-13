//! Entry kinds, roles, domains, and grant/data wire enums.

use serde::{Deserialize, Serialize};

/// Domain strings written into `signed_bytes` (UTF-8 + 0x00 terminator).
pub mod domain {
    /// Birth entry domain (`lastdb-birth-v1`). Doc prose said "birth material in chain"; OpenAPI/kind uses this fixed string.
    pub const BIRTH: &str = "lastdb-birth-v1";
    /// Data / mutation domain.
    pub const DATA: &str = "lastdb-mutation-v1";
    /// Grant domain.
    pub const GRANT: &str = "lastdb-grant-v1";
    /// Schema declaration domain.
    pub const SCHEMA: &str = "lastdb-schema-v1";
    /// Blob delete domain.
    pub const BLOB_DELETE: &str = "lastdb-blob-delete-v1";
    /// Publisher heads attestation domain.
    pub const HEADS: &str = "lastdb-heads-v1";
    /// Publisher relay list domain.
    pub const RELAYS: &str = "lastdb-relays-v1";
    /// Multi-change bundle domain.
    pub const BUNDLE: &str = "lastdb-bundle-v1";
    /// Snapshot domain.
    pub const SNAPSHOT: &str = "lastdb-snapshot-v1";
}

/// Wire kind discriminant (OpenAPI `kind` field).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    /// First publisher-device chain entry.
    Birth,
    /// Record mutation (direct or proposal).
    Data,
    /// Encrypted multi-change batch, signed by the publisher.
    Bundle,
    /// Grant of a role, optionally until a time. Grants only add.
    Grant,
    /// Schema declaration for a namespace used by later data entries.
    Schema,
    /// Publisher blob reclaim marker.
    BlobDelete,
    /// Publisher tip vector for hidden-entry detection.
    Heads,
    /// Publisher-signed relay URL list.
    Relays,
    /// Publisher-signed name of a database snapshot and the stream positions it covers.
    Snapshot,
}

impl EntryKind {
    /// Every kind this build knows, in the order of the wire documents.
    pub const ALL: [Self; 9] = [
        Self::Birth,
        Self::Data,
        Self::Bundle,
        Self::Grant,
        Self::Schema,
        Self::BlobDelete,
        Self::Heads,
        Self::Relays,
        Self::Snapshot,
    ];

    /// The wire `kind` string.
    #[must_use]
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Birth => "birth",
            Self::Data => "data",
            Self::Bundle => "bundle",
            Self::Grant => "grant",
            Self::Schema => "schema",
            Self::BlobDelete => "blob_delete",
            Self::Heads => "heads",
            Self::Relays => "relays",
            Self::Snapshot => "snapshot",
        }
    }

    /// The kind a wire `kind` string names. `None` for a kind this build does not know.
    #[must_use]
    pub fn from_wire(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.wire() == name)
    }

    /// The `namespace` every entry of this kind carries: the kind's own name. `None` for
    /// `data` and `schema`, whose namespace is the application's (or
    /// [`crate::SEALED_NAMESPACE`]) and is part of the signed bytes.
    #[must_use]
    pub const fn fixed_namespace(self) -> Option<&'static str> {
        match self {
            Self::Data | Self::Schema => None,
            Self::Birth
            | Self::Bundle
            | Self::Grant
            | Self::BlobDelete
            | Self::Heads
            | Self::Relays
            | Self::Snapshot => Some(self.wire()),
        }
    }

    /// Domain string for this kind.
    #[must_use]
    pub const fn domain(self) -> &'static str {
        match self {
            Self::Birth => domain::BIRTH,
            Self::Data => domain::DATA,
            Self::Bundle => domain::BUNDLE,
            Self::Grant => domain::GRANT,
            Self::Schema => domain::SCHEMA,
            Self::BlobDelete => domain::BLOB_DELETE,
            Self::Heads => domain::HEADS,
            Self::Relays => domain::RELAYS,
            Self::Snapshot => domain::SNAPSHOT,
        }
    }

    /// Publisher-only kinds (owner from birth may author).
    #[must_use]
    pub const fn is_publisher_kind(self) -> bool {
        matches!(
            self,
            Self::Birth
                | Self::Grant
                | Self::Schema
                | Self::BlobDelete
                | Self::Heads
                | Self::Relays
                | Self::Snapshot
        )
    }
}

/// Data stream flag: direct mutation vs proposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum StreamKind {
    /// Applied content (publisher or granted write).
    Direct,
    /// Proposal; content only after publisher incorporation.
    Proposal,
}

impl StreamKind {
    /// Wire `u8` in signed bytes: 0=direct, 1=proposal.
    #[must_use]
    pub const fn wire_byte(self) -> u8 {
        match self {
            Self::Direct => 0,
            Self::Proposal => 1,
        }
    }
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

impl Grantee {
    /// Wire tag: 0=`any`, 1=member (+32-byte key).
    #[must_use]
    pub const fn tag(self) -> u8 {
        match self {
            Self::Any => 0,
            Self::Member(_) => 1,
        }
    }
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
