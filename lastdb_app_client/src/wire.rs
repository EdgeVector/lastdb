//! The request and reply shapes of `contracts/snapshots/lastdb-app-api.openapi.json` that this client names.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::{ApiError, Error, Result};
use crate::files::{FileInfo, FileLink, FilePatch, InlineFileInfo};

/// A key. A request may omit `range`; a reply carries both fields, each a string or null.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Key {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
}

impl Key {
    /// A key with a hash and no range.
    #[must_use]
    pub fn hash(hash: &str) -> Self {
        Self {
            hash: Some(hash.to_owned()),
            range: None,
        }
    }

    /// A key with a hash and a range.
    #[must_use]
    pub fn hash_range(hash: &str, range: &str) -> Self {
        Self {
            hash: Some(hash.to_owned()),
            range: Some(range.to_owned()),
        }
    }
}

/// One read of a `read` list. At most 64 go in one list.
#[derive(Debug, Clone, Serialize)]
pub struct Read {
    schema: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<Key>,
    #[serde(skip_serializing_if = "Option::is_none")]
    range: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    via: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keys_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file_dir: Option<String>,
}

impl Read {
    fn on(schema: &str) -> Self {
        Self {
            schema: schema.to_owned(),
            database: None,
            key: None,
            range: None,
            via: None,
            limit: None,
            cursor: None,
            keys_only: None,
            file: None,
            file_dir: None,
        }
    }

    /// The record at one key.
    #[must_use]
    pub fn key(schema: &str, key: Key) -> Self {
        Self {
            key: Some(key),
            ..Self::on(schema)
        }
    }

    /// A range, in one of the forms of `Range` in `contracts/snapshots/lastdb-app-api.openapi.json`: `{"hash": h}`,
    /// `{"hash": h, "prefix": p}`, `{"hash": h, "start": a, "end": b}`, and with [`Read::via`] the
    /// typed forms of a marked field (`{"prefix": [v]}`, `{"start": [v], "end": [w]}`).
    #[must_use]
    pub fn range(schema: &str, range: Value) -> Self {
        Self {
            range: Some(range),
            ..Self::on(schema)
        }
    }

    /// The primary keys of the whole schema, a page at a time ([`Read::cursor`] to continue).
    #[must_use]
    pub fn key_list(schema: &str) -> Self {
        Self {
            keys_only: Some(true),
            ..Self::on(schema)
        }
    }

    /// Read through the field `field`, which the schema marks as an alternate key or as sorted.
    #[must_use]
    pub fn via(mut self, field: &str) -> Self {
        self.via = Some(field.to_owned());
        self
    }

    /// The page size. The node caps it at 1000.
    #[must_use]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// The `next_cursor` of the previous page.
    #[must_use]
    pub fn cursor(mut self, cursor: &str) -> Self {
        self.cursor = Some(cursor.to_owned());
        self
    }

    /// Return keys, not records.
    #[must_use]
    pub fn keys_only(mut self) -> Self {
        self.keys_only = Some(true);
        self
    }

    /// Request a readable local path (`file.path`) for each record that holds a `file`.
    #[must_use]
    pub fn file(mut self) -> Self {
        self.file = Some(true);
        self
    }

    /// Request that attached files be placed under `dir` (owner socket only, with `file: true`).
    #[must_use]
    pub fn file_dir(mut self, dir: &str) -> Self {
        self.file_dir = Some(dir.to_owned());
        self
    }

    /// Read from this database (an id or a name). Omit it for the personal database.
    #[must_use]
    pub fn database(mut self, database: &str) -> Self {
        self.database = Some(database.to_owned());
        self
    }
}

/// One record of a page.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Record {
    pub key: Key,
    pub revision: String,
    pub record: Value,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub updated_by: Option<String>,
    #[serde(default)]
    pub file: Option<FileInfo>,
    #[serde(default)]
    pub inline_file: Option<InlineFileInfo>,
}

/// A page of records. `next_cursor` is `None` on the last page.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct RecordsPage {
    pub records: Vec<Record>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// A page of keys.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct KeysPage {
    pub keys: Vec<Key>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// The answer to one read of a list. A failed read is an answer, not an `Err`: the list answers
/// 200 and the other reads in it are good.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    Records(RecordsPage),
    Keys(KeysPage),
    Error(ApiError),
}

impl Answer {
    pub(crate) fn parse(item: &Value) -> Result<Self> {
        let unexpected =
            |error: serde_json::Error| Error::Unexpected(format!("a read answer: {error}"));
        if let Some(error) = item.get("error") {
            return Ok(Self::Error(crate::client::api_error(200, error, None)));
        }
        if item.get("keys").is_some() {
            return serde_json::from_value(item.clone())
                .map(Self::Keys)
                .map_err(unexpected);
        }
        serde_json::from_value(item.clone())
            .map(Self::Records)
            .map_err(unexpected)
    }

    /// The refusal of this read, when it failed.
    #[must_use]
    pub fn refusal(&self) -> Option<&ApiError> {
        match self {
            Self::Error(error) => Some(error),
            _ => None,
        }
    }

    /// The page of records, or the failure of the read.
    ///
    /// # Errors
    /// The node's refusal of this read, or [`Error::Unexpected`] for a page of keys.
    pub fn into_records(self) -> Result<RecordsPage> {
        match self {
            Self::Records(page) => Ok(page),
            Self::Error(error) => Err(error.into()),
            Self::Keys(_) => Err(Error::Unexpected("a page of keys, not records".into())),
        }
    }

    /// The page of keys, or the failure of the read.
    ///
    /// # Errors
    /// The node's refusal of this read, or [`Error::Unexpected`] for a page of records.
    pub fn into_keys(self) -> Result<KeysPage> {
        match self {
            Self::Keys(page) => Ok(page),
            Self::Error(error) => Err(error.into()),
            Self::Records(_) => Err(Error::Unexpected("a page of records, not keys".into())),
        }
    }
}

/// One mutation of a `write` list. The list commits all or nothing.
#[derive(Debug, Clone, Serialize)]
pub struct Write {
    schema: String,
    op: &'static str,
    key: Key,
    #[serde(skip_serializing_if = "Option::is_none")]
    record: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<FilePatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inline_file: Option<FilePatch>,
}

impl Write {
    fn op(op: &'static str, schema: &str, key: Key) -> Self {
        Self {
            schema: schema.to_owned(),
            op,
            key,
            record: None,
            revision: None,
            database: None,
            file: None,
            inline_file: None,
        }
    }

    /// Create a record. A record at that key is a [`Error::Conflict`] with reason `exists`.
    #[must_use]
    pub fn create(schema: &str, key: Key, record: Value) -> Self {
        Self {
            record: Some(record),
            ..Self::op("create", schema, key)
        }
    }

    /// Replace the record whose revision is `revision`. Another revision is an
    /// [`Error::Conflict`] with reason `revision`; no record, reason `absent`.
    #[must_use]
    pub fn replace(schema: &str, key: Key, record: Value, revision: &str) -> Self {
        Self {
            record: Some(record),
            revision: Some(revision.to_owned()),
            ..Self::op("replace", schema, key)
        }
    }

    /// Delete the record whose revision is `revision`.
    #[must_use]
    pub fn delete(schema: &str, key: Key, revision: &str) -> Self {
        Self {
            revision: Some(revision.to_owned()),
            ..Self::op("delete", schema, key)
        }
    }

    /// Attach a file by path on `create` or `replace`.
    #[must_use]
    pub fn file(mut self, link: FileLink) -> Self {
        self.file = Some(FilePatch::Link(link));
        self
    }

    /// Clear the record's file on `replace` (sends `"file": null`).
    #[must_use]
    pub fn clear_file(mut self) -> Self {
        self.file = Some(FilePatch::Clear);
        self
    }

    /// Attach an inline file (at most 64 KiB) by path on `create` or `replace`.
    #[must_use]
    pub fn inline_file(mut self, link: FileLink) -> Self {
        self.inline_file = Some(FilePatch::Link(link));
        self
    }

    /// Clear the record's inline file on `replace` (sends `"inline_file": null`).
    #[must_use]
    pub fn clear_inline_file(mut self) -> Self {
        self.inline_file = Some(FilePatch::Clear);
        self
    }

    /// Write in this database (an id or a name). Omit it for the personal database.
    #[must_use]
    pub fn database(mut self, database: &str) -> Self {
        self.database = Some(database.to_owned());
        self
    }
}

/// What a write became.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Written {
    /// HTTP 200: the list is on disk. One new revision for each mutation, in order.
    Applied { revisions: Vec<String> },
    /// HTTP 202: this node may only propose; the write is a proposal now.
    Pending {
        mutation_id: String,
        submission_sequence: u64,
    },
}

impl Written {
    pub(crate) fn parse(status: u16, body: &Value, expected_count: usize) -> Result<Self> {
        let text = |name: &str| body.get(name).and_then(Value::as_str).map(str::to_owned);
        if status == 202 {
            let sequence = body.get("submission_sequence").and_then(Value::as_u64);
            return match (text("mutation_id"), sequence) {
                (Some(mutation_id), Some(submission_sequence)) => Ok(Self::Pending {
                    mutation_id,
                    submission_sequence,
                }),
                _ => Err(Error::Unexpected(format!("a pending write reply: {body}"))),
            };
        }
        if status != 200 {
            return Err(Error::Unexpected(format!(
                "write returned unexpected HTTP {status}: {body}"
            )));
        }
        let revisions: Vec<String> = body
            .get("revisions")
            .and_then(Value::as_array)
            .and_then(|list| {
                list.iter()
                    .map(|item| item.as_str().map(str::to_owned))
                    .collect::<Option<Vec<String>>>()
            })
            .filter(|list| list.len() == expected_count)
            .ok_or_else(|| Error::Unexpected(format!("a write reply: {body}")))?;
        Ok(Self::Applied { revisions })
    }
}

pub(crate) fn read_body(reads: &[Read]) -> Value {
    json!({ "reads": reads })
}

pub(crate) fn write_body(mutations: &[Write]) -> Value {
    json!({ "mutations": mutations })
}
