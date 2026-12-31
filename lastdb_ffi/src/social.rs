//! Phone database and record calls, compiled only with the `embedded` feature.
//!
//! A `cfg` on a method of the main `Node` export is dropped, and a build
//! without this feature then looks the method up and fails. These exports
//! live in their own impl so that build does not see them.

use std::path::Path;

use lastdb_node::embedded;

use crate::{FfiError, Node};

/// One database in the registry.
#[derive(uniffi::Record)]
pub struct DatabaseInfo {
    pub id: String,
    pub name: String,
}

/// One primary key. `range` is absent for a hash-only schema.
#[derive(uniffi::Record)]
pub struct RecordAddress {
    pub hash: String,
    pub range: Option<String>,
}

/// One live record. `record_json` is the field object.
#[derive(uniffi::Record)]
pub struct StoredRecord {
    pub hash: String,
    pub range: Option<String>,
    pub revision: String,
    pub record_json: String,
}

/// Bytes the phone already holds. They are staged outside the LastDB home.
#[derive(uniffi::Record)]
pub struct AttachedBytes {
    pub name: Option<String>,
    pub media_type: Option<String>,
    pub bytes: Vec<u8>,
}

/// A complete record write. A replacement sends every field, with no merge.
#[derive(uniffi::Record)]
pub struct RecordWrite {
    pub database: String,
    pub schema: String,
    pub hash: String,
    pub range: Option<String>,
    pub record_json: String,
    pub file: Option<AttachedBytes>,
    pub inline_file: Option<AttachedBytes>,
}

/// What became of a write.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum WriteResult {
    /// The record is stored on this device, at this revision.
    Applied { revision: String },
    /// This node may only propose changes to the database, and the owner decides. The record
    /// does not change until then. `write_status` says how it ended.
    Pending { mutation_id: String },
}

/// What became of a delete.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DeleteResult {
    /// The key held no live record.
    NotFound,
    Deleted,
    /// As `WriteResult::Pending`.
    Pending {
        mutation_id: String,
    },
}

/// What became of a write that waited for the owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum WriteState {
    /// Not decided, or the decision has not arrived.
    Pending,
    /// The owner took it. Final.
    Published,
    /// The owner did not take it. Final.
    NotAccepted,
    /// This node proposed nothing under that id.
    Unknown,
}

#[uniffi::export]
impl Node {
    /// Words for a node this process just created, until confirmation.
    ///
    /// The seed stays in the core. The words are not logged.
    ///
    /// # Errors
    ///
    /// This node was not new, or the phrase was already confirmed.
    pub fn recovery_phrase(&self) -> Result<String, FfiError> {
        self.inner.recovery_phrase().map_err(FfiError::node)
    }

    /// Drop the phrase. The seed stays in the core.
    ///
    /// # Errors
    ///
    /// The phrase was already confirmed, or this node was not new.
    pub fn confirm_recovery_phrase(&self) -> Result<(), FfiError> {
        self.inner.confirm_recovery_phrase().map_err(FfiError::node)
    }

    /// Create `name` and declare the schemas in `setup`.
    ///
    /// `setup` is a JSON array of `{ "app_id", "schema" }` supplied by the
    /// app. A reserved namespace is refused.
    ///
    /// # Errors
    ///
    /// The document or the name was refused, or a schema did not load.
    pub fn create_database(&self, name: &str, setup: &[u8]) -> Result<DatabaseInfo, FfiError> {
        self.inner
            .create_database(name, setup)
            .map(listed)
            .map_err(FfiError::node)
    }

    /// Every database in the registry.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn list_databases(&self) -> Result<Vec<DatabaseInfo>, FfiError> {
        self.inner
            .list_databases()
            .map(|rows| rows.into_iter().map(listed).collect())
            .map_err(FfiError::node)
    }

    /// Write one record: applied at once, or pending where this node may only propose.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, the file's content hash
    /// is not the key, or the write was refused.
    pub fn put_record(&self, write: RecordWrite) -> Result<WriteResult, FfiError> {
        let RecordWrite {
            database,
            schema,
            hash,
            range,
            record_json,
            file,
            inline_file,
        } = write;
        let file = file.as_ref().map(borrowed);
        let inline = inline_file.as_ref().map(borrowed);
        self.inner
            .put_record(lastdb_node::embedded::SocialWrite {
                database: &database,
                schema: &schema,
                hash: &hash,
                range: range.as_deref(),
                record_json: &record_json,
                file,
                inline,
            })
            .map(|written| match written {
                embedded::WriteResult::Applied { revision } => WriteResult::Applied { revision },
                embedded::WriteResult::Pending { mutation_id } => {
                    WriteResult::Pending { mutation_id }
                }
            })
            .map_err(FfiError::node)
    }

    /// What became of a write that returned `Pending`. The owner's decision arrives with a
    /// sync; this reads this device only.
    ///
    /// # Errors
    ///
    /// There is no such database, `mutation_id` is not an id, or the read failed.
    pub fn write_status(&self, database: &str, mutation_id: &str) -> Result<WriteState, FfiError> {
        self.inner
            .write_status(database, mutation_id)
            .map(|state| match state {
                embedded::WriteState::Pending => WriteState::Pending,
                embedded::WriteState::Published => WriteState::Published,
                embedded::WriteState::NotAccepted => WriteState::NotAccepted,
                embedded::WriteState::Unknown => WriteState::Unknown,
            })
            .map_err(FfiError::node)
    }

    /// The live record, or none.
    ///
    /// # Errors
    ///
    /// The schema is outside the setup, or the read was refused.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Option<String> and does not lift Option<&str>"
    )]
    pub fn get_record(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<String>,
    ) -> Result<Option<StoredRecord>, FfiError> {
        self.inner
            .get_record(database, schema, hash, range.as_deref())
            .map(|found| found.map(stored))
            .map_err(FfiError::node)
    }

    /// Delete the live record at this key: at once, or pending where this node may only propose.
    ///
    /// # Errors
    ///
    /// The schema is outside the setup, the record changed during the delete,
    /// or the write was refused.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Option<String> and does not lift Option<&str>"
    )]
    pub fn delete_record(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<String>,
    ) -> Result<DeleteResult, FfiError> {
        self.inner
            .delete_record(database, schema, hash, range.as_deref())
            .map(|deleted| match deleted {
                embedded::DeleteResult::NotFound => DeleteResult::NotFound,
                embedded::DeleteResult::Deleted => DeleteResult::Deleted,
                embedded::DeleteResult::Pending { mutation_id } => {
                    DeleteResult::Pending { mutation_id }
                }
            })
            .map_err(FfiError::node)
    }

    /// Primary keys of `schema`, up to 4096.
    ///
    /// # Errors
    ///
    /// The schema is outside the setup, or it holds more keys than this returns.
    pub fn list_records(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Vec<RecordAddress>, FfiError> {
        self.inner
            .list_records(database, schema)
            .map(|keys| keys.into_iter().map(address).collect())
            .map_err(FfiError::node)
    }

    /// Original bytes of a file-backed record.
    ///
    /// # Errors
    ///
    /// The schema is outside the setup, or this node does not hold the original.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Option<String> and does not lift Option<&str>"
    )]
    pub fn read_original(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<String>,
    ) -> Result<Vec<u8>, FfiError> {
        self.inner
            .read_original(database, schema, hash, range.as_deref())
            .map_err(FfiError::node)
    }

    /// Thumbnail bytes, or none when the record has no inline file.
    ///
    /// # Errors
    ///
    /// The schema is outside the setup, or the inline file is unreadable.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Option<String> and does not lift Option<&str>"
    )]
    pub fn read_inline(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<String>,
    ) -> Result<Option<Vec<u8>>, FfiError> {
        self.inner
            .read_inline(database, schema, hash, range.as_deref())
            .map_err(FfiError::node)
    }

    /// This node's public key, 64 lowercase hex characters.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn node_key(&self) -> Result<String, FfiError> {
        self.inner.node_key().map_err(FfiError::node)
    }

    /// This home's device id, 64 lowercase hex characters.
    ///
    /// # Errors
    ///
    /// The id could not be read or written.
    pub fn device_id(&self) -> Result<String, FfiError> {
        self.inner.device_id().map_err(FfiError::node)
    }
}

/// Restore `database_ids` into a fresh home from `phrase`.
///
/// Equivalent to `lastdb cloud restore --recovery-phrase-stdin --into
/// <home> --database <id>`. The destination mints a new device id. The phrase
/// is not logged.
///
/// # Errors
///
/// The phrase is invalid, the home is not fresh, or the relay has nothing to
/// restore.
#[uniffi::export]
pub fn restore_from_recovery_phrase(
    phrase: String,
    destination: &str,
    relay_url: &str,
    database_ids: &[String],
) -> Result<(), FfiError> {
    lastdb_node::embedded::restore_from_recovery_phrase(
        phrase,
        Path::new(destination),
        relay_url,
        database_ids,
    )
    .map_err(FfiError::node)
}

#[uniffi::export]
impl Node {
    /// True while an open database has entries the relay has not acknowledged.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn spool_pending(&self) -> Result<bool, FfiError> {
        self.inner.spool_pending().map_err(FfiError::node)
    }
}

pub(crate) fn listed(row: lastdb_node::embedded::ListedDatabase) -> DatabaseInfo {
    DatabaseInfo {
        id: row.id,
        name: row.name,
    }
}

fn stored(row: lastdb_node::embedded::SocialRecord) -> StoredRecord {
    StoredRecord {
        hash: row.hash,
        range: row.range,
        revision: row.revision,
        record_json: row.record_json,
    }
}

fn address(row: lastdb_node::embedded::SocialAddress) -> RecordAddress {
    RecordAddress {
        hash: row.hash,
        range: row.range,
    }
}

fn borrowed(file: &AttachedBytes) -> lastdb_node::embedded::SocialBytes<'_> {
    lastdb_node::embedded::SocialBytes {
        name: file.name.as_deref(),
        media_type: file.media_type.as_deref(),
        bytes: &file.bytes,
    }
}
