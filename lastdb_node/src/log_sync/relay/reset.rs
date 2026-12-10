//! `database.reset`: the publisher erases what the relay holds of a personal database.

use relay_protocol::{DatabaseReset, DatabaseResetRequest, Feature, StreamPosition};

use super::{RelayClient, StreamHead};

/// A reset that the relay answers `done: false` is repeated; this many calls is the end.
const MAX_CALLS: usize = 64;

impl RelayClient {
    /// Erase every stream, entry and file the relay holds of `database_id`, on the condition
    /// that its streams are exactly `streams` (as the node just listed them). Only the
    /// publisher `publisher_hex` may, and only while no other key writes or reads the database.
    /// The relay keeps no tombstone, so the next `birth` of the same id is a first birth.
    pub(in crate::log_sync) async fn reset(
        &self,
        database_id: &str,
        publisher_hex: &str,
        streams: &[StreamHead],
    ) -> Result<(), String> {
        let announced = self.announced_revision();
        if !relay_protocol::supports(announced, Feature::DatabaseReset) {
            return Err(format!(
                "the relay does not erase a database yet (it serves relay protocol revision {}, and the erase needs {}); the old backup is unchanged",
                announced.map_or_else(|| "unknown".to_owned(), |rev| rev.to_string()),
                Feature::DatabaseReset.since()
            ));
        }
        if let Some(other) = streams.iter().find(|s| s.writer != publisher_hex) {
            return Err(format!(
                "the relay holds a stream of another key ({}) in this database; only a personal database that no one else writes can be erased",
                other.writer
            ));
        }
        let request = DatabaseResetRequest {
            database_id: database_id.to_owned(),
            heads: streams
                .iter()
                .map(|s| StreamPosition {
                    writer_key: None,
                    device_id: s.device_id.clone(),
                    writer_seq: s.head_seq,
                })
                .collect(),
        };
        for _ in 0..MAX_CALLS {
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
        Err("the relay did not finish erasing the database; ask again to go on".into())
    }
}
