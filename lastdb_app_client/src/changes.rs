//! Request and reply types for `POST /v1/x/changes`.

use serde::{Deserialize, Serialize};

use crate::wire::Key;

/// A `changes` request: the entries after a saved position.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Changes {
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schemas: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refresh: Option<bool>,
}

impl Changes {
    /// Entries numbered above `after` (the `through` of the previous reply).
    #[must_use]
    pub fn after(mut self, after: u64) -> Self {
        self.after = Some(after);
        self
    }

    /// The most entries to examine. The node caps it at 500.
    #[must_use]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Only these schemas.
    #[must_use]
    pub fn schemas(mut self, schemas: &[&str]) -> Self {
        self.schemas = Some(schemas.iter().map(|name| (*name).to_owned()).collect());
        self
    }

    /// Follow this database (an id or a name). Omit it for the personal database.
    #[must_use]
    pub fn database(mut self, database: &str) -> Self {
        self.database = Some(database.to_owned());
        self
    }

    /// Record foreground demand for a relay refresh in the background.
    /// The reply still uses the local feed immediately; later polls may reflect new data.
    #[must_use]
    pub fn refresh(mut self, refresh: bool) -> Self {
        self.refresh = Some(refresh);
        self
    }
}

/// One changed record.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ChangeEntry {
    pub seq: u64,
    pub schema: String,
    pub key: Key,
    pub deleted: bool,
}

/// The reply to `changes`. Save `through` as the next `after`. A `gap` means entries were lost:
/// read the records again. A different `id` means a restore replaced the database.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ChangesReply {
    pub id: String,
    pub head: u64,
    pub through: u64,
    pub gap: bool,
    pub changes: Vec<ChangeEntry>,
}
