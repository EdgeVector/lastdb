//! A read through an alternate key that LastDB is filling waits for the fill.
//!
//! A schema update that adds or changes a key fills it from the records the
//! schema holds (`fold_db_core::key_fill`). Until the fill ends, the entries
//! of the records it has not reached are missing, so a read through that key
//! would leave records out. The read waits instead, at most [`FILL_WAIT`], and
//! is then refused with [`FILLING`]: the caller reads again. Reads through
//! other keys and by primary key do not wait.
//!
//! A caller that takes one read view for a whole request (the node does)
//! waits before it takes the view and compares the epoch after the read: the
//! waits inside this crate cannot move a view the caller already holds.

use super::QueryExecutor;
use crate::schema::types::{Query, SchemaError};
use lastdb_model::field_key_id::alternate_field_key_id;
use std::time::{Duration, Instant};

/// The longest a read waits for a fill.
///
/// The CI proof `key_change_proof.py` prints the time of a fill. A fill
/// writes about 128 entries in one commit, so the keys of most schemas are
/// filled well inside this limit and their readers only see a slower read.
/// The limit stays far below the 30 seconds a client waits for a reply, so a
/// read through the key of a very large schema gets the refusal, not a
/// timeout.
pub const FILL_WAIT: Duration = Duration::from_secs(10);

/// The refusal of a read through a key that is still being filled after the wait.
pub const FILLING: &str =
    "alternate key filling; LastDB is computing this key from the records, read again";

impl QueryExecutor {
    /// The number that moves when a fill of this store begins or ends.
    #[must_use]
    pub fn fill_epoch(&self) -> u64 {
        self.db_ops.records().key_fills().epoch()
    }

    /// Wait until the key `query` reads through is not being filled. Returns
    /// [`Self::fill_epoch`] as it was when the key was seen ready: a read
    /// whose view was taken after that, with the number unchanged at its end,
    /// saw every entry of the key.
    pub async fn await_key_fill(&self, query: &Query) -> Result<u64, SchemaError> {
        let fills = self.db_ops.records().key_fills();
        let started = Instant::now();
        loop {
            let epoch = fills.epoch();
            let Some(name) = query.key_name.as_deref() else {
                return Ok(epoch);
            };
            let schema = self
                .schema_manager
                .get_schema_metadata(&query.schema_name)?;
            let declared = schema.filter(|schema| {
                let keys = schema.record_keys.as_ref();
                keys.is_some_and(|keys| keys.alternates.contains_key(name))
            });
            let Some(schema) = declared else {
                return Ok(epoch);
            };
            if fills
                .state(&alternate_field_key_id(&schema, name))
                .is_none()
            {
                return Ok(epoch);
            }
            let left = FILL_WAIT.saturating_sub(started.elapsed());
            if left.is_zero() || !fills.changed(epoch, left).await {
                return Err(SchemaError::Blocked(FILLING.into()));
            }
        }
    }
}
