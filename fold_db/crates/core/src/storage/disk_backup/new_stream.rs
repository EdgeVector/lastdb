//! Go on writing one store on a new device stream.

use super::accepted::OwnStream;
use crate::schema::types::LogRow;
use crate::storage::disk_pack::{transaction, PackRuntime};
use crate::storage::error::{StorageError, StorageResult};
use crate::storage::format::metadata::Metadata;
use crate::storage::format::METADATA_NAMESPACE;
use std::sync::Arc;

impl PackRuntime {
    /// Replace what the spool holds of an earlier device stream with `own`: the unsent entries,
    /// signed again from sequence 1 of the stream of this store's author. `None` when nothing
    /// was unsent: the new stream then starts with the next write. `rows` are the signed-log
    /// rows that name the entries by their new ids.
    ///
    /// The records, their stamps and the author clock stay. Call it before the store is served.
    /// It commits in two steps, and the same call again finishes an interrupted one.
    pub async fn continue_on_new_stream(
        self: &Arc<Self>,
        own: Option<OwnStream>,
        rows: &[LogRow],
    ) -> StorageResult<()> {
        let frontier = self.physical.current_root().frontier();
        let head = own.as_ref().map(|own| own.head.clone());
        self.reset_accepted(frontier, own).await.map_err(|error| {
            StorageError::invalid(format!("the spool did not take a new stream: {error:?}"))
        })?;
        let runtime = Arc::clone(self);
        self.replay_accepted(transaction::scope(Arc::clone(self), async move {
            if let Some(head) = &head {
                Metadata::continue_restored_stream(&runtime, head).await?;
            }
            let store = runtime.open_store(METADATA_NAMESPACE);
            Metadata::new(store, Arc::clone(&runtime))
                .stage_signed_log_rows(rows)
                .await
                .map_err(|error| StorageError::invalid(error.to_string()))
        }))
        .await?;
        self.flush_native().await?;
        Ok(())
    }
}
