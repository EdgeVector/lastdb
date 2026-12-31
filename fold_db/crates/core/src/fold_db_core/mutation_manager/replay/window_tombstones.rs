//! Scan of the applied deletes of one schema, for lowered-window recovery.

use super::MutationManager;
use crate::schema::types::field::FilterUtils;
use crate::schema::types::SchemaError;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};

impl MutationManager {
    pub(super) async fn scan_schema_delete_tombstones(
        &self,
        schema_name: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), SchemaError> {
        let record_prefix = format!("{RECORD_PREFIX}{}:", record_space_uuid(schema_name));
        let prefix = format!("{}:{record_prefix}", disk_format::kv::APPLIED_DELETE_FAMILY);
        let end = FilterUtils::create_prefix_end(&prefix)?;
        let start = after.map_or_else(|| prefix.clone(), |cursor| format!("{cursor}\0"));
        let rows = self
            .db_ops
            .read_scope()
            .await?
            .run_result(async {
                self.db_ops
                    .records()
                    .reader()
                    .scan_range_paged(start.as_bytes(), end.as_bytes(), limit)
                    .await
                    .map_err(SchemaError::from)
            })
            .await?;
        let has_more = rows.len() == limit;
        let next = if has_more {
            rows.last()
                .and_then(|(k, _)| std::str::from_utf8(k).ok().map(str::to_owned))
        } else {
            None
        };
        let addresses = rows
            .into_iter()
            .filter_map(|(raw_key, _)| {
                std::str::from_utf8(&raw_key)
                    .ok()
                    .and_then(|k| k.strip_prefix(disk_format::kv::APPLIED_DELETE_FAMILY))
                    .and_then(|s| s.strip_prefix(':'))
                    .filter(|s| s.starts_with(&record_prefix))
                    .map(str::to_owned)
            })
            .collect();
        Ok((addresses, next))
    }
}
