//! `database.reset`: the owner erases what the relay holds of a personal database.

use relay_protocol::{DatabaseReset, DatabaseResetRequest, StreamPosition};

use super::{RelayClient, StreamHead};

/// A reset that the relay answers `done: false` is repeated; this many calls is the end.
const MAX_CALLS: usize = 64;

impl RelayClient {
    /// Erase every stream, entry and file the relay holds of `database_id`, on the condition
    /// that its streams are exactly `streams` (as the node just listed them). Only the
    /// owner `owner_hex` may, and only while no other key writes or reads the database.
    /// The relay keeps no tombstone, so the next `creation` of the same id is a first creation.
    pub(in crate::log_sync) async fn reset(
        &self,
        database_id: &str,
        owner_hex: &str,
        streams: &[StreamHead],
    ) -> Result<(), super::CallError> {
        if let Some(other) = streams.iter().find(|s| s.writer != owner_hex) {
            return Err(super::CallError::text(format!(
                "the relay holds a stream of another key ({}) in this database; only a personal database that no one else writes can be erased",
                other.writer
            )));
        }
        let request = DatabaseResetRequest {
            database_id: database_id.to_owned(),
            heads: streams
                .iter()
                .map(|s| StreamPosition {
                    signer: None,
                    stream: s.stream.clone(),
                    seq: s.head_seq,
                })
                .collect(),
        };
        for _ in 0..MAX_CALLS {
            self.forget_discovery(database_id);
            let answer = self.call::<DatabaseReset>(&request).await?;
            tracing::info!(
                target: "lastdbd::log_sync",
                entries = answer.entries_deleted,
                blobs = answer.blobs_deleted,
                bytes = answer.released_bytes,
                done = answer.done,
                "relay copy of the database erased"
            );
            if answer.done {
                return Ok(());
            }
        }
        Err(super::CallError::text(
            "the relay did not finish erasing the database; ask again to go on",
        ))
    }
}
