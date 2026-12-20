//! Read the existing replay floor in the local write's pinned transaction.

use super::{read_err, Metadata, ReplayStamp, ReplayTarget, Res, SchemaError, WINNER_SLOT};

impl Metadata {
    /// Use the same target and slot convention as `stage_replay_stamps`.
    pub(crate) async fn replay_winner_floor(
        &self,
        rows: &[(ReplayTarget<'_>, Option<&'static str>)],
    ) -> Res<Option<u64>> {
        let mut floor = None;
        // One mutation can touch several slots. Bound temporary rows and keep
        // even large internal batches below the store's 10,000-key call limit.
        for page in rows.chunks(1024) {
            self.require_scope().map_err(read_err)?;
            let keys = page
                .iter()
                .map(|(target, slot)| target.key(slot.unwrap_or(WINNER_SLOT)).into_bytes())
                .collect();
            let stamps = self.store.get_many(keys).await.map_err(read_err)?;
            if stamps.len() != page.len() {
                return Err(SchemaError::InvalidData(
                    "incomplete replay winner read".into(),
                ));
            }
            for bytes in stamps.into_iter().flatten() {
                let stamp: ReplayStamp = serde_json::from_slice(&bytes).map_err(read_err)?;
                floor = floor.max(Some(stamp.time_ms));
            }
        }
        Ok(floor)
    }
}
