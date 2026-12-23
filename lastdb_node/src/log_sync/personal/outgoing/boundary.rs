//! A segment upload can finish before the append that names it. If the
//! sender stops there, more writes can arrive before the next attempt.
//! Preserve the end of a short batch so the retry produces the same bytes.
//! The spool alone decides which entries are confirmed.

use super::super::{attachment_index::digest, snapshot_state::file_of};
use super::{owned, Batch, Ctx, RelayClient, SignedEntry, PAGE};
use crate::profile::private_fs as disk;
use mutation_log::EntryId;
use std::path::Path;

const INVALID: &str = "the pending log upload does not match the signed queue";

pub(super) async fn resume_or_save(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    batch: Batch,
) -> Result<Batch, String> {
    if !owned(ctx) && !client.uses_hosted_log_put() {
        return Ok(batch);
    }
    let binding = format!(
        "{}\n{}\n{}\n{}\n{}",
        client.base,
        ctx.database_id,
        ctx.creation_entry_id.to_hex(),
        ctx.node_hex,
        ctx.device_hex
    );
    let name = format!("segment-end-v1-{}", digest(binding.as_bytes()));
    let path = file_of(&ctx.host.home, &ctx.database_id, &name);
    tokio::task::spawn_blocking(move || prepare(&path, batch))
        .await
        .map_err(|_| "the pending log upload worker stopped".to_owned())?
}

fn prepare(path: &Path, mut batch: Batch) -> Result<Batch, String> {
    if let Some(bytes) =
        disk::read_limited(path, 128).map_err(|_| "cannot read the pending log upload")?
    {
        let (after, through, id): (u64, u64, EntryId) =
            serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
        if through <= after {
            return Err(INVALID.into());
        }
        // A completed batch needs no second file write. Its boundary is
        // obsolete as soon as the durable spool position covers it.
        if through > batch.after {
            if after != batch.after {
                return Err(INVALID.into());
            }
            let n = usize::try_from(through - after).map_err(|_| INVALID)?;
            let last = batch.entries.get(n - 1).ok_or(INVALID)?;
            if last.header().seq != through || last.id() != id {
                return Err(INVALID.into());
            }
            batch.entries.truncate(n);
            batch
                .files
                .truncate(batch.entries.iter().filter(|e| names_file(e)).count());
            batch.through = through;
            return Ok(batch);
        }
    }
    // A full page cannot grow. Read the saved end first, since this
    // full page could itself be a retry of a shorter one.
    if batch.entries.len() < PAGE as usize
        && batch
            .entries
            .iter()
            .any(|e| matches!(e, SignedEntry::Data { .. }))
    {
        let last = batch.entries.last().ok_or(INVALID)?;
        let bytes =
            serde_json::to_vec(&(batch.after, batch.through, last.id())).map_err(|_| INVALID)?;
        disk::write_private(path, &bytes).map_err(|_| "cannot save the pending log upload")?;
    }
    Ok(batch)
}

fn names_file(entry: &SignedEntry) -> bool {
    matches!(entry, SignedEntry::Data { body, .. } if body.file.is_some())
}
