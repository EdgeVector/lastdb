//! `POST /app/v6/write` request, file attachment, and reply types.

use serde::{Deserialize, Serialize};

use crate::define_literal_tag;
use crate::types::{DatabaseName, FieldValues, KeyInput, SchemaName};

define_literal_tag!(enum OpCreate = "create");
define_literal_tag!(enum OpReplace = "replace");
define_literal_tag!(enum OpDelete = "delete");
define_literal_tag!(enum StatusPending = "pending");
define_literal_tag!(enum StatusApplied = "applied");

#[cfg(feature = "schema")]
struct PositiveU64;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for PositiveU64 {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PositiveU64".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "integer", "minimum": 1 })
    }
}

/// A regular file outside the LastDB home. The request carries no bytes. A path the node cannot link is invalid_request, and the message does not say whether the path exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct FileLink {
    pub path: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub media_type: Option<String>,
}

/// Three-state file field on `replace`: absent keeps, `null` clears, object links.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum FilePatch {
    #[default]
    Absent,
    Clear,
    Link(FileLink),
}

impl FilePatch {
    /// True when the field should be omitted during serialization.
    #[must_use]
    pub const fn is_absent(&self) -> bool {
        matches!(self, Self::Absent)
    }

    /// Serde `deserialize_with` helper mapping JSON `null` to `Clear` and an object to `Link`.
    ///
    /// # Errors
    /// Propagates deserialization errors from [`FileLink`].
    pub fn deserialize_present<'de, D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(match Option::<FileLink>::deserialize(deserializer)? {
            None => Self::Clear,
            Some(link) => Self::Link(link),
        })
    }
}

impl Serialize for FilePatch {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Absent | Self::Clear => serializer.serialize_none(),
            Self::Link(link) => link.serialize(serializer),
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for FilePatch {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "FilePatch".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let link = generator.subschema_for::<FileLink>().to_value();
        schemars::Schema::try_from(serde_json::json!({
            "oneOf": [{ "type": "null" }, link]
        }))
        .expect("valid file patch schema")
    }
}

/// A create. It carries a record and no revision. A revision on a create is HTTP 400. A create may also link a file and an inline file by path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct WriteCreate {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    pub op: OpCreate,
    pub key: KeyInput,
    pub record: FieldValues,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FileLink"))]
    pub file: Option<FileLink>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FileLink"))]
    pub inline_file: Option<FileLink>,
}

/// A replace. It carries a record and the revision it replaces. A replace without a revision or without a record is HTTP 400. A file path links that file. JSON null clears the record's file, and the node frees the bytes when no record names them. Omitting file keeps the record's file. inline_file follows the same Absent/Clear/Link rules and holds at most 64 KiB.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct WriteReplace {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    pub op: OpReplace,
    pub key: KeyInput,
    pub record: FieldValues,
    pub revision: String,
    /// A path links that file. JSON null clears the record's file. Omitting the field keeps the record's file.
    #[serde(
        default,
        skip_serializing_if = "FilePatch::is_absent",
        deserialize_with = "FilePatch::deserialize_present"
    )]
    pub file: FilePatch,
    /// A path links that inline file (at most 64 KiB). JSON null clears it. Omitting the field keeps the record's inline file.
    #[serde(
        default,
        skip_serializing_if = "FilePatch::is_absent",
        deserialize_with = "FilePatch::deserialize_present"
    )]
    pub inline_file: FilePatch,
}

/// A delete. It carries the revision it deletes, no record, no file, and no inline_file. A record, a file, or an inline_file is HTTP 400. LastDB reads the stored record to find the entries to remove.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct WriteDelete {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    pub op: OpDelete,
    pub key: KeyInput,
    pub revision: String,
}

crate::unions::tagged_union! {
    /// One mutation, selected by op: a create, a replace, or a delete. The node refuses a list that breaks those shapes with HTTP 400 and sets error.index. A condition that does not hold is HTTP 409. reason is exists, absent, or revision.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum WriteItem by "op" {
        Create(WriteCreate) = "create",
        Replace(WriteReplace) = "replace",
        Delete(WriteDelete) = "delete",
    }
}

/// Every mutation names the same database. The list commits all or nothing. An empty list is HTTP 400.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct WriteRequest {
    #[cfg_attr(feature = "schema", schemars(extend("minItems" = 1, "maxItems" = 1024)))]
    pub mutations: Vec<WriteItem>,
}

/// A write that became a proposal. The record changes when a node that may decide the proposal publishes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct WritePending {
    pub status: StatusPending,
    /// The id of the proposal: the Idempotency-Key of the request, or the id the node made.
    pub mutation_id: String,
    #[cfg_attr(feature = "schema", schemars(with = "PositiveU64"))]
    pub submission_sequence: u64,
}

/// `POST /app/v6/write` 200 applied reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct WriteResult {
    pub status: StatusApplied,
    /// The number of mutations committed. Equal to the length of revisions.
    #[cfg_attr(feature = "schema", schemars(with = "PositiveU64"))]
    pub written: usize,
    /// The new revision of each mutation, in request order.
    #[cfg_attr(feature = "schema", schemars(extend("minItems" = 1)))]
    pub revisions: Vec<String>,
}

/// `POST /app/v6/write` success reply: 200 applied or 202 pending.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum WriteReply {
    Applied(WriteResult),
    Pending(WritePending),
}

impl From<WriteResult> for WriteReply {
    fn from(result: WriteResult) -> Self {
        Self::Applied(result)
    }
}

impl From<WritePending> for WriteReply {
    fn from(pending: WritePending) -> Self {
        Self::Pending(pending)
    }
}
