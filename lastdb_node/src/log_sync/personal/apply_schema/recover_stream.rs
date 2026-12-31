//! Read the applied entries of every writer again, for schema-fence record recovery.

use std::collections::BTreeMap;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;

use super::super::direct_snapshot::SelectedSnapshot;
use super::super::Ctx;
use super::recover::{consider_entry, Candidate, RecoveryScope};
use crate::log_sync::direct_r2::reader::history::Log;

/// The candidates among the entries that the log holds and this node applied. An entry that
/// `snapshot` holds too is marked.
pub(super) async fn collect_from_log(
    ctx: &Ctx<'_>,
    scope: &RecoveryScope<'_>,
    log: &Log<'_>,
    snapshot: Option<&SelectedSnapshot>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<(), String> {
    let streams = &log.roster.streams;
    let names: Vec<String> = streams
        .iter()
        .map(|row| format!("{}:{}", row.signer, row.stream))
        .collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for (stream, head) in streams.iter().zip(heads) {
        let Some(head) = head.filter(|held| held.seq > 0) else {
            continue;
        };
        let covered = snapshot
            .and_then(|held| {
                let mut cursors = held.manifest.cursors.iter();
                cursors.find(|row| row.stream == stream.stream)
            })
            .map_or(0, |row| row.next_mutation_seq.saturating_sub(1));
        log.replay(ctx.database, stream, &head, |entry| {
            let in_snapshot = entry.header().seq <= covered;
            consider_entry(ctx, scope, entry, None, in_snapshot, candidates);
        })
        .await?;
    }
    Ok(())
}
