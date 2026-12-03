//! File and inline-file request/reply types for `contracts/snapshots/lastdb-app-api.openapi.json`.

use serde::{Deserialize, Serialize};

/// A file or inline-file link in a `/v1/write` mutation (`path` plus optional labels).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FileLink {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
}

impl FileLink {
    /// Link a file on disk at `path`.
    #[must_use]
    pub fn path(path: &str) -> Self {
        Self {
            path: path.to_owned(),
            name: None,
            media_type: None,
        }
    }

    /// Optional display name for the attachment.
    #[must_use]
    pub fn name(mut self, name: &str) -> Self {
        self.name = Some(name.to_owned());
        self
    }

    /// Optional MIME media type for the attachment.
    #[must_use]
    pub fn media_type(mut self, media_type: &str) -> Self {
        self.media_type = Some(media_type.to_owned());
        self
    }
}

/// File metadata returned on a read reply when the record carries a `file`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct FileInfo {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub media_type: Option<String>,
    pub size: u64,
    #[serde(default)]
    pub local: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
}

/// Inline file metadata and standard base64 `data` returned along with a record.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct InlineFileInfo {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub media_type: Option<String>,
    pub size: u64,
    pub sha256: String,
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FilePatch {
    Clear,
    Link(FileLink),
}

impl Serialize for FilePatch {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Clear => serializer.serialize_none(),
            Self::Link(link) => link.serialize(serializer),
        }
    }
}
