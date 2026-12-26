//! Accepted-body section DTOs for sealed log entries.

use std::borrow::Cow;
use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::dto_store::{FileMarkerRow, KeyValueRow};

/// File attachment section inside [`AcceptedBodyRow`]. A member this build does not know is
/// read past, as in the body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AcceptedFileSectionRow<'a> {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub missing: bool,
    /// File version targeted by a missing notice. Absent for a pre-sync file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_at: Option<crate::dto_store_replay::ReplayStampRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sealed_sha256: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_type: Option<Cow<'a, str>>,
    /// Chunk map when the file is transferred as native 16 MiB windows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunks: Option<Cow<'a, crate::dto_store::FileChunksRow>>,
    /// Digests of sealed transfer chunk blobs, in chunk order. Present with `chunks`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_blobs: Option<Cow<'a, Vec<String>>>,
    /// Sealed byte lengths of `transfer_blobs`, same order. Present with `chunks`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_bytes: Option<Cow<'a, Vec<u64>>>,
    /// Sealed byte length of the transfer manifest named by `DataBody.file`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_bytes: Option<u64>,
    pub cleared: bool,
}

/// Inline attachment section inside [`AcceptedBodyRow`]. A member this build does not know is
/// read past, as in the body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AcceptedInlineSectionRow<'a> {
    pub cleared: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marker: Option<Cow<'a, FileMarkerRow>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Cow<'a, str>>,
}

/// The values of [`AcceptedBodyRow::kind`]: the one definition of the content kinds. The
/// writer of a body and its reader both name a kind from here.
pub mod accepted_kind {
    /// A schema change.
    pub const SCHEMA: &str = "schema";
    /// A record write with no file.
    pub const RECORD: &str = "record";
    /// A record write that names a file.
    pub const FILE: &str = "file";
    /// A record write that carries an inline file.
    pub const INLINE: &str = "inline";
    /// Every kind this build writes and applies.
    pub const ALL: [&str; 4] = [SCHEMA, RECORD, FILE, INLINE];

    /// True when `kind` is one this build applies. A body of another kind is not damage: a
    /// newer LastDB wrote it, and the stream that holds it waits for a build that knows it.
    #[must_use]
    pub fn known(kind: &str) -> bool {
        ALL.contains(&kind)
    }
}

pub use crate::accepted_member;

/// Canonical plaintext body sealed inside each signed log entry (`version = 1`).
///
/// A reader takes `version`, `kind` and `crit` first, before any other member:
///
/// - A `version` above [`crate::versions::ACCEPTED_BODY_VERSION`] needs a newer LastDB. It is
///   not damage: the entry is not applied, and its stream waits for a build that reads it.
/// - A `kind` this build does not know ([`accepted_kind`]) is read the same way.
/// - `crit` lists the members a reader must understand to apply the body. A name in it that
///   this build does not read ([`accepted_member`]) is read the same way. A writer lists a new
///   member here when applying the body without it would be wrong.
///
/// Every other member is open: a member this build does not know is read past and the entry is
/// applied. The member is not lost: it stays in the signed frame, whose exact bytes every
/// holder keeps and passes on.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AcceptedBodyRow<'a> {
    pub version: u16,
    pub mutation_id: Cow<'a, str>,
    pub kind: Cow<'a, str>,
    /// The members a reader must understand to apply the body. Empty in every body this build
    /// writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crit: Vec<Cow<'a, str>>,
    pub schema: Cow<'a, str>,
    pub action: Cow<'a, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<Cow<'a, KeyValueRow>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<Cow<'a, BTreeMap<String, Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<AcceptedFileSectionRow<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inline_file: Option<AcceptedInlineSectionRow<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition_id: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition: Option<Value>,
}
