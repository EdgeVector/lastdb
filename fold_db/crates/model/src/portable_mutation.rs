//! Local author stamps, applied-delete markers, and record replacement intents.

pub use disk_format::dto_store::{
    AppliedDeleteRow as AppliedDelete, PortableMutationError, PositionRow as Position,
    StampRow as Stamp, StreamId, StreamProgressRow as StreamProgress,
};

pub mod record_replacement {
    use crate::keys::KeyValue;
    use crate::record_value::FileMarker;
    use schema_types::record_keys::RecordKeys;
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    use std::collections::BTreeMap;

    pub use disk_format::dto_store::{
        RecordMetadataRow as RecordMetadata, CREATED_BY_META_KEY, UPDATED_BY_META_KEY,
    };

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct RecordTarget {
        pub schema: String,
        pub key: KeyValue,
    }

    impl RecordTarget {
        pub fn validate(&self, def: &RecordKeys) -> Result<(), String> {
            def.validate()?;
            if self.schema.is_empty() {
                return Err("a record target requires a schema".into());
            }
            def.primary
                .validate_coordinates(self.key.hash.as_deref(), self.key.range.as_deref())?;
            Ok(())
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
    pub enum RecordExpectation {
        Absent,
        Revision { revision: String },
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct RecordReplacement {
        pub target: RecordTarget,
        pub expected: RecordExpectation,
        pub fields: BTreeMap<String, Value>,
        pub metadata: Option<RecordMetadata>,
        pub file: Option<FileMarker>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub inline_file: Option<FileMarker>,
        /// Present when this write installs a chunked record file.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub file_chunks: Option<disk_format::dto_store::FileChunksRow>,
    }

    impl RecordReplacement {
        pub fn validate(&self, def: &RecordKeys) -> Result<(), String> {
            self.target.validate(def)?;
            if matches!(&self.expected, RecordExpectation::Revision { revision } if revision.is_empty())
            {
                return Err("a replacement revision must be nonempty".into());
            }
            if self.file.as_ref().is_some_and(|f| !f.has_valid_hash()) {
                return Err("a record file marker requires a lowercase SHA-256".into());
            }
            if self.inline_file.as_ref().is_some_and(|f| !f.fits_inline()) {
                return Err("an inline file marker has an invalid digest, label or size".into());
            }
            match (&self.file, &self.file_chunks) {
                (None, Some(_)) => {
                    return Err("file chunks require a file marker".into());
                }
                (Some(marker), Some(chunks)) if !chunks.is_well_formed(marker.size_bytes) => {
                    return Err("the file chunk map does not match its marker".into());
                }
                _ => {}
            }
            Ok(())
        }
    }
}
