//! Canonical `POST /v1/read` request, record, file, and reply DTOs.

use serde::{Deserialize, Serialize};

use crate::error::ErrorEnvelope;
use crate::range::Range;
use crate::tags::{OnlyFalse, OnlyTrue};
#[cfg(feature = "schema")]
use crate::types::Nullable;
use crate::types::{DatabaseName, FieldValues, Key, KeyInput, SchemaName};

#[cfg(feature = "schema")]
struct InlineFileSize;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for InlineFileSize {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "InlineFileSize".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "integer",
            "minimum": 0,
            "maximum": crate::limits::MAX_INLINE_FILE_BYTES
        })
    }
}

/// A read by one key. A keyed read accepts limit 0. The page default is 100. A limit above 1000 is capped at 1000 and is not rejected. The cursor is URL-safe base64 with no padding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadByKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    pub key: KeyInput,
    /// The name of a field marked as an alternate key or as sorted. Omit it to use the primary key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub via: Option<String>,
    /// Page size. Omit it for 100. Values above 1000 are capped at 1000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
    /// Opaque token from next_cursor of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub cursor: Option<String>,
    /// Return keys instead of records. Omit it for false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub keys_only: Option<bool>,
    /// When true, each record file includes path. Omit it for false. On the owner socket, file_dir names the folder that path is written into.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub file: Option<bool>,
    /// Owner socket only. Absolute path of a directory that exists, is owned by the calling user, and is not group or world writable. Requires file. The node writes a held file there as the content hash, mode 0600, and returns that path. Refused on the app socket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub file_dir: Option<String>,
}

/// A read by one of the three range forms. A range read accepts limit 0. The page default is 100. A limit above 1000 is capped at 1000 and is not rejected. The cursor is URL-safe base64 with no padding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadByRange {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    pub range: Range,
    /// The name of a field marked as an alternate key or as sorted. Omit it to use the primary key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub via: Option<String>,
    /// Page size. Omit it for 100. Values above 1000 are capped at 1000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
    /// Opaque token from next_cursor of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub cursor: Option<String>,
    /// Return keys instead of records. Omit it for false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub keys_only: Option<bool>,
    /// When true, each record file includes path. Omit it for false. On the owner socket, file_dir names the folder that path is written into.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub file: Option<bool>,
    /// Owner socket only. Absolute path of a directory that exists, is owned by the calling user, and is not group or world writable. Requires file. The node writes a held file there as the content hash, mode 0600, and returns that path. Refused on the app socket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub file_dir: Option<String>,
}

/// Lists the primary keys of the schema. The node returns invalid_request on that item inside HTTP 200 when limit is 0. The page default is 100. A limit above 1000 is capped at 1000 and is not rejected. The cursor is a storage key. via, file, and file_dir are not properties of this form. The node also returns that item error when a key list sets them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadKeyList {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    /// Must be true. This form lists primary keys.
    pub keys_only: OnlyTrue,
    /// Page size. Omit it for 100. Values above 1000 are capped at 1000. Zero is invalid_request on this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
    /// Opaque storage key from next_cursor of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub cursor: Option<String>,
}

/// No key and no range, and keys_only is absent or false. The node accepts this shape and returns invalid_request on that item inside HTTP 200. A read of records still names a key or a range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadWithoutKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    pub schema: SchemaName,
    /// Name of a field marked as an alternate key or as sorted. With no key and no range the node returns invalid_request on this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub via: Option<String>,
    /// Page size. This form does not run a read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub limit: Option<usize>,
    /// Opaque token. This form does not run a read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub cursor: Option<String>,
    /// Must be false when present. Omit it for the same item error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "OnlyFalse"))]
    pub keys_only: Option<OnlyFalse>,
    /// When set with no key and no range, the node returns invalid_request on this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub file: Option<bool>,
    /// When set with no key and no range, the node returns invalid_request on this item. On a keyed read it is owner-socket only and requires file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub file_dir: Option<String>,
}

/// One read. A key and a range together match none of these forms. The node still parses that combination and returns invalid_request on that item inside HTTP 200. A key list that also sets via, file, or file_dir does the same and also matches none of these forms. A keyed cursor is URL-safe base64 with no padding. A key-list cursor is a storage key. Both are opaque strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum ReadItem {
    ByKey(ReadByKey),
    ByRange(ReadByRange),
    KeyList(ReadKeyList),
    WithoutKey(ReadWithoutKey),
}

/// `POST /v1/read` request body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadRequest {
    /// At least one read and at most 64. An empty list or a longer list is HTTP 400.
    #[cfg_attr(feature = "schema", schemars(extend("minItems" = 1, "maxItems" = 64)))]
    pub reads: Vec<ReadItem>,
}

/// Present when the record has a file. name and media_type are null when the marker has none. size is the byte length. local is the path on this device, or null when this device does not have the bytes. path is present only when the read set file to true: a string when this device has the file, null when LastDB holds the bytes and there is no folder to place them. On the app socket that folder is the grant's data folder. On the owner socket it is file_dir. Other properties are allowed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct FileInfo {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub name: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub media_type: Option<String>,
    pub size: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub local: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub path: Option<Option<String>>,
}

/// Present when the record has an inline file. name and media_type are null when the marker has none. size is the byte length. sha256 is the lowercase hex content hash of the inline bytes. data is standard base64 of the inline bytes, fetched along with the record. Inline bytes are not placed as a path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InlineFileInfo {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub name: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub media_type: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "InlineFileSize"))]
    pub size: u64,
    /// Lowercase hex SHA-256 of the inline bytes.
    pub sha256: String,
    /// Standard base64 of the inline bytes.
    pub data: String,
}

/// One record. created_by and updated_by are lowercase hex node keys set by the database. The node omits each key when the record has no value for it. It does not send null. file is null when the record has no file. inline_file is null when the record has no inline file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub key: Key,
    pub revision: String,
    /// Lowercase hex node key of the creator. Omitted when the record has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub created_by: Option<String>,
    /// Lowercase hex node key of the writer of this revision. Omitted when the record has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub updated_by: Option<String>,
    pub record: FieldValues,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<FileInfo>"))]
    pub file: Option<FileInfo>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<InlineFileInfo>"))]
    pub inline_file: Option<InlineFileInfo>,
}

/// One page of records returned for a `/v1/read` item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadRecordsPage {
    pub records: Vec<Record>,
    /// Null when this is the last page. Otherwise an opaque cursor.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
}

/// One page of keys returned for a `keys_only` `/v1/read` item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadKeysPage {
    pub keys: Vec<Key>,
    /// Null when this is the last page. A schema key list uses a storage key. A keyed read uses URL-safe base64.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub next_cursor: Option<String>,
}

/// A records page, a keys page, or one item error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum ReadResult {
    Records(ReadRecordsPage),
    Keys(ReadKeysPage),
    Error(ErrorEnvelope),
}

/// `POST /v1/read` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReadReply {
    /// One entry per request item, in order.
    #[cfg_attr(feature = "schema", schemars(extend("minItems" = 1)))]
    pub results: Vec<ReadResult>,
}
