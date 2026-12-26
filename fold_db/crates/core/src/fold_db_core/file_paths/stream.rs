//! Stream locally stored file chunks to an export without assembling the whole file.

use super::super::FoldDB;
use crate::error::FoldDbError;
use crate::schema::types::KeyValue;
use crate::storage::current_keys::families::record_file_path;
use crate::storage::local_file_ref;
use lastdb_model::record_value::FileMarker;

impl FoldDB {
    /// Write a chunked owned file to `writer`, one verified chunk at a time.
    /// Returns `false` when this record has no complete set of local chunks.
    pub async fn stream_owned_file_chunks(
        &self,
        schema_name: &str,
        key: &KeyValue,
        expected: &FileMarker,
        writer: &mut (dyn std::io::Write + Send),
    ) -> Result<bool, FoldDbError> {
        self.db_ops
            .read_scope()
            .await?
            .run_result(async {
                let (rk, record) = self.read_file_record(schema_name, key).await?;
                let Some((marker, ver)) = record
                    .as_ref()
                    .and_then(|r| r.file.as_ref().zip(r.file_version.as_ref()))
                else {
                    return Ok(false);
                };
                if marker != expected {
                    return Err(FoldDbError::Database(
                        "the record file changed during the read".into(),
                    ));
                }
                let path = record_file_path(&rk, ver)?;
                if local_file_ref::referenced_path(&self.db_ops.native_runtime(), &path, marker)?
                    .is_some()
                {
                    return Ok(false);
                }
                let Some(chunks) = record.as_ref().and_then(|r| r.file_chunks.as_ref()) else {
                    return Ok(false);
                };
                self.db_ops
                    .records()
                    .format
                    .stream_chunked_file(&path, marker, chunks, writer)
                    .await
            })
            .await
    }
}
