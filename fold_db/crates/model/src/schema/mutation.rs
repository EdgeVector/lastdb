//! Mutation intents, wire operations, and sealed capability tokens for record file writes.

use super::types::{cas::CasExpectation, key_value::KeyValue};
use super::SchemaError;
use crate::portable_mutation::record_replacement::RecordTarget;
use crate::record_value::FileMarker;
use disk_format::dto_store_replay::ReplayStampRow;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Default)]
pub struct FileWriteIssuer {
    identity: Arc<()>,
}

struct Issued<T> {
    issuer: Arc<()>,
    marker: FileMarker,
    data: T,
}

impl<T: PartialEq> PartialEq for Issued<T> {
    fn eq(&self, o: &Self) -> bool {
        Arc::ptr_eq(&self.issuer, &o.issuer) && self.marker == o.marker && self.data == o.data
    }
}

#[derive(Clone, PartialEq)]
pub struct SealedRecordFile {
    inner: Arc<Issued<Vec<u8>>>,
}

impl SealedRecordFile {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }
}

#[derive(Clone, PartialEq)]
pub struct LocalFileReference {
    inner: Arc<Issued<PathBuf>>,
}

impl LocalFileReference {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.inner.data
    }
}

/// A verified log entry whose attachment is fetched on first use. This
/// capability stays in memory and can only be admitted by its issuing store.
#[derive(Clone, PartialEq)]
pub struct DeferredRecordFile {
    inner: Arc<Issued<(String, String, u64)>>,
}

impl DeferredRecordFile {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }

    /// The ordering timestamp can be clamped during replay. The signed
    /// position remains the same.
    #[must_use]
    pub fn matches_position(&self, stamp: &ReplayStampRow) -> bool {
        let (signer, stream, seq) = &self.inner.data;
        signer == &stamp.signer && stream == &stamp.stream && *seq == stamp.seq
    }
}

impl FileWriteIssuer {
    #[must_use]
    pub fn issue(&self, marker: FileMarker, data: Vec<u8>) -> FileWrite {
        FileWrite::Put(SealedRecordFile {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data,
            }),
        })
    }

    #[must_use]
    pub fn issue_local(&self, marker: FileMarker, data: PathBuf) -> FileWrite {
        FileWrite::LocalPath(LocalFileReference {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data,
            }),
        })
    }

    #[must_use]
    pub fn issue_deferred(&self, marker: FileMarker, stamp: &ReplayStampRow) -> FileWrite {
        FileWrite::Deferred(DeferredRecordFile {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data: (stamp.signer.clone(), stamp.stream.clone(), stamp.seq),
            }),
        })
    }

    #[must_use]
    pub fn admit_deferred(&self, file: &DeferredRecordFile) -> bool {
        Arc::ptr_eq(&self.identity, &file.inner.issuer)
    }

    #[must_use]
    pub fn admit(&self, file: SealedRecordFile) -> Option<Vec<u8>> {
        Arc::ptr_eq(&self.identity, &file.inner.issuer)
            .then(|| Arc::try_unwrap(file.inner).map_or_else(|p| p.data.clone(), |p| p.data))
    }

    #[must_use]
    pub fn admit_local<'a>(&self, file: &'a LocalFileReference) -> Option<&'a Path> {
        Arc::ptr_eq(&self.identity, &file.inner.issuer).then_some(file.path())
    }
}

#[derive(Clone, PartialEq)]
pub enum FileWrite {
    Put(SealedRecordFile),
    LocalPath(LocalFileReference),
    Deferred(DeferredRecordFile),
    /// Reserved for a confirmed missing file, preserving its record marker.
    Missing,
    Clear,
}

impl FileWrite {
    #[must_use]
    pub fn row_len(&self) -> usize {
        self.sealed_row().map_or(0, <[u8]>::len)
    }

    #[must_use]
    pub fn sealed_row(&self) -> Option<&[u8]> {
        match self {
            Self::Put(file) => Some(&file.inner.data),
            Self::LocalPath(_) | Self::Deferred(_) | Self::Missing | Self::Clear => None,
        }
    }

    #[must_use]
    pub fn local_reference(&self) -> Option<&LocalFileReference> {
        match self {
            Self::LocalPath(file) => Some(file),
            Self::Put(_) | Self::Deferred(_) | Self::Missing | Self::Clear => None,
        }
    }
}

impl fmt::Debug for FileWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Put(file) => f
                .debug_struct("Put")
                .field("marker", file.marker())
                .field("row_bytes", &self.row_len())
                .finish(),
            Self::LocalPath(file) => f
                .debug_struct("LocalPath")
                .field("marker", file.marker())
                .finish_non_exhaustive(),
            Self::Deferred(_) => f.write_str("Deferred"),
            Self::Missing => f.write_str("Missing"),
            Self::Clear => f.write_str("Clear"),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MutationType {
    Create,
    Replace,
    Delete,
    Purge,
}

/// One row of the signed-log family that a write stages in its own commit.
/// The store does not read the value. `None` deletes the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRow {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Mutation {
    pub uuid: String,
    pub schema_name: String,
    pub record_fields: HashMap<String, Value>,
    pub key_value: KeyValue,
    pub file: Option<FileMarker>,
    pub mutation_type: MutationType,
    pub source_file_name: Option<String>,
    pub metadata: Option<HashMap<String, String>>,
    /// Lowercase hex of the writer. The node sets this. It is not on the wire.
    pub writer: Option<String>,
    /// Set only when installing a saved record. Both values are copied, including when absent.
    pub copied_authorship: Option<(Option<String>, Option<String>)>,
    pub imported_written_at: Option<u64>,
    pub expected: CasExpectation,
    pub erase_caller: Option<&'static str>,
    pub erase_written_before_nanos: Option<u64>,
    pub file_write: Option<FileWrite>,
    /// Signed version targeted by a missing-file update, if there was one.
    pub missing_at: Option<ReplayStampRow>,
    /// A conditional availability annotation, distinct from reinstalling a
    /// previously annotated snapshot row during schema reconciliation.
    pub missing_notice: bool,
    pub inline_write: Option<crate::record_value::InlineWrite>,
    pub definition_id: Option<String>,
    /// Opaque bytes for the signer of the entry this write becomes. The store
    /// passes them to the author and does not read them.
    pub log_note: Option<Vec<u8>>,
    /// Signed-log rows staged in the commit of this write.
    pub log_rows: Vec<LogRow>,
    /// Internal replay-recovery flag: carry only older subslots (`FILE_SLOT`, `INLINE_SLOT`,
    /// `CREATED_CTX`) onto an existing or recovered compatible fields winner without installing
    /// `record_fields` or `WINNER_SLOT`.
    pub replay_subslots_only: bool,
}

impl Mutation {
    #[must_use]
    pub fn with_uuid(
        uuid: String,
        target: RecordTarget,
        record_fields: HashMap<String, Value>,
        mutation_type: MutationType,
        expected: CasExpectation,
    ) -> Self {
        Self {
            uuid,
            schema_name: target.schema,
            record_fields,
            key_value: target.key,
            file: None,
            mutation_type,
            source_file_name: None,
            metadata: None,
            writer: None,
            copied_authorship: None,
            imported_written_at: None,
            expected,
            erase_caller: None,
            erase_written_before_nanos: None,
            file_write: None,
            missing_at: None,
            missing_notice: false,
            inline_write: None,
            definition_id: None,
            log_note: None,
            log_rows: Vec::new(),
            replay_subslots_only: false,
        }
    }

    #[must_use]
    pub fn target(&self) -> RecordTarget {
        RecordTarget {
            schema: self.schema_name.clone(),
            key: self.key_value.clone(),
        }
    }

    pub fn validate_record_intent(&self) -> Result<(), SchemaError> {
        let invalid = |msg: &str| SchemaError::InvalidData(msg.into());
        if !(1..=128).contains(&self.uuid.len()) {
            return Err(invalid(
                "a mutation requires a stable id of at most 128 bytes",
            ));
        }
        let valid_cas = match (&self.mutation_type, &self.expected) {
            (MutationType::Create, CasExpectation::Absent) => true,
            (
                MutationType::Replace | MutationType::Delete | MutationType::Purge,
                CasExpectation::Revision { revision },
            ) => !revision.is_empty(),
            _ => false,
        };
        if !valid_cas {
            return Err(invalid(
                "create requires absent; replace/delete/purge require a record revision",
            ));
        }
        if matches!(
            self.mutation_type,
            MutationType::Delete | MutationType::Purge
        ) && (!self.record_fields.is_empty()
            || self.file.is_some()
            || self.metadata.is_some()
            || self.source_file_name.is_some()
            || self.file_write.is_some()
            || self.inline_write.is_some())
        {
            return Err(invalid(
                "a deletion carries keys and revision, without record content",
            ));
        }
        Ok(())
    }
}
