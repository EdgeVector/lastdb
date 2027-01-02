//! Retire the existing accepted spool only after the exact direct-R2 receipt.

mod attach;
mod attach_progress;

use std::path::Path;

use cloud_log_storage::{BundleCursor, WriteTarget};
use fold_db::storage::disk_backup::accepted::UploadPosition;

use super::{batch_after, commit_head, confirm, next_batch, position, Ctx};
use crate::log_sync::direct_r2::{DirectWriter, PendingBundle, PreparedBundle, WriteOutcome};
use crate::log_sync::personal::shared_send;
use crate::log_sync::publish_state;
use crate::log_sync::relay::RelayClient;

/// Result of publishing the next staged bundle. Pending and clone-conflict keep the journal.
pub(in crate::log_sync::personal) enum BundleWrite {
    Idle,
    Confirmed(Box<PreparedBundle>),
    Pending,
    CloneConflict,
}

/// An isolated owner upload with an explicit file cursor and durable journal.
pub(in crate::log_sync::personal) struct DirectUpload<'a> {
    pub(in crate::log_sync::personal) writer: &'a DirectWriter,
    pub(in crate::log_sync::personal) journal: &'a Path,
    pub(in crate::log_sync::personal) owner: &'a str,
    pub(in crate::log_sync::personal) generation: &'a str,
    pub(in crate::log_sync::personal) read_key: &'a [u8; 32],
    /// Relay that serves the attachment routes (`attachment/put`).
    pub(in crate::log_sync::personal) attachment_relay: &'a str,
}

impl DirectUpload<'_> {
    /// Return the fully confirmed file; persist its next index before retiring its journal.
    /// Idle when nothing is queued, or the current grant keeps the next file queued.
    /// Pending and clone-conflict leave the staged journal in place.
    pub(in crate::log_sync::personal) async fn publish_next(
        &self,
        ctx: &Ctx<'_>,
        cursor: BundleCursor,
    ) -> Result<BundleWrite, crate::log_sync::direct_r2::AdmissionError> {
        let local = position(ctx).await?;
        let Some(prepared) = stage_next(
            ctx,
            cursor,
            local.seq,
            &StageTarget {
                journal: self.journal,
                owner: self.owner,
                prefix: self.writer.prefix(),
                generation: self.generation,
                read_key: self.read_key,
            },
        )
        .await?
        else {
            return Ok(BundleWrite::Idle);
        };
        let last = prepared
            .decoded
            .entries
            .last()
            .ok_or("direct R2 file is empty")?;
        let before = cursor
            .next_mutation_seq
            .checked_sub(1)
            .ok_or("zero direct R2 mutation")?;
        let through = last.header().seq;
        if local.seq != local.spool_through || (local.seq != before && local.seq != through) {
            return Err("direct R2 spool is not at either boundary of the staged file".into());
        }
        if local.seq == through
            && !ctx
                .own_head()
                .await?
                .is_some_and(|head| head.seq == through && head.hash == last.id().to_hex())
        {
            return Err("native head disagrees with the confirmed direct R2 file".into());
        }
        // A file the spool already retired is up: only its journal is left.
        if local.seq == before && held_by_grant(ctx, &prepared).await? {
            return Ok(BundleWrite::Idle);
        }
        // Attachments stay on B2. Put them through the enrolled relay before the R2 bundle.
        // When local.seq == through, confirm_admitted already retired the spool; the
        // prior attempt put those files before confirming, so do not rebuild from spool.
        attach::publish_bundle_files(ctx, self.attachment_relay, &prepared, local.seq == through)
            .await?;
        let target = WriteTarget::Bundle {
            database_id: ctx.database_id.clone(),
            generation: self.generation.to_owned(),
            stream: cursor.stream.to_hex(),
            bundle_index: cursor.next_bundle_index,
        };
        // Pending and clone-conflict preserve the outbox; only a receipt advances local state.
        match self.writer.put_bundle_checked(target, &prepared).await? {
            WriteOutcome::Committed(_) => {}
            WriteOutcome::Pending => return Ok(BundleWrite::Pending),
            WriteOutcome::CloneConflict => return Ok(BundleWrite::CloneConflict),
        }
        if local.seq == before {
            confirm_admitted(ctx, last, before, through).await?;
        }
        let status = ctx.runtime.accepted_status();
        let left = status.head.saturating_sub(status.acked);
        publish_state::note_confirmed(&ctx.database_id, left);
        Ok(BundleWrite::Confirmed(Box::new(prepared)))
    }
}

/// Give each write that waits now its place in the own stream, without a log file: the first
/// snapshot, cut next, holds it. Its attachments go to the attachment relay.
pub(in crate::log_sync::personal) async fn number_waiting(
    ctx: &Ctx<'_>,
    attachment_relay: &str,
) -> Result<(), String> {
    let through = ctx.runtime.accepted_status().head;
    while position(ctx).await?.spool_through < through {
        let Some(batch) = next_batch(ctx).await? else {
            break;
        };
        if !batch.files.is_empty() {
            let client = RelayClient::for_host(ctx.host, attachment_relay)?;
            attach::put_files(ctx, &client, &batch).await?;
        }
        let last = batch.entries.last().ok_or("a batch holds no entry")?;
        confirm_admitted(ctx, last, batch.after, batch.through).await?;
    }
    Ok(())
}

/// Put the attachments of each write that waits now on the attachment relay. The writes stay in
/// the spool. Returns the last one that was looked at.
pub(in crate::log_sync) async fn put_waiting_files(
    ctx: &Ctx<'_>,
    attachment_relay: &str,
) -> Result<u64, String> {
    let through = ctx.runtime.accepted_status().head;
    let mut after = position(ctx).await?.spool_through;
    while after < through {
        let Some(batch) = batch_after(ctx, after).await? else {
            break;
        };
        if !batch.files.is_empty() {
            let client = RelayClient::for_host(ctx.host, attachment_relay)?;
            attach::put_files(ctx, &client, &batch).await?;
        }
        after = batch.through;
    }
    Ok(after)
}

/// Durable staging inputs for one file.
pub(in crate::log_sync::personal) struct StageTarget<'a> {
    pub(in crate::log_sync::personal) journal: &'a Path,
    pub(in crate::log_sync::personal) owner: &'a str,
    pub(in crate::log_sync::personal) prefix: Option<&'a str>,
    pub(in crate::log_sync::personal) generation: &'a str,
    pub(in crate::log_sync::personal) read_key: &'a [u8; 32],
}

/// Keep the file queued when the current grant does not admit its entries, and report why.
/// The relay sender holds the same entries. The turn goes on to read the other writers.
async fn held_by_grant(ctx: &Ctx<'_>, prepared: &PreparedBundle) -> Result<bool, String> {
    let reason = shared_send::refusal(ctx, &prepared.decoded.entries).await?;
    let held = reason.is_some();
    if let Some(reason) = &reason {
        let status = ctx.runtime.accepted_status();
        let pending = status.head.saturating_sub(status.acked);
        publish_state::note_pending(&ctx.database_id, pending);
        publish_state::note_failure(&ctx.database_id, reason);
    }
    publish_state::note_grant_refusal(&ctx.database_id, reason);
    Ok(held)
}

// One staging path for the live DEV writer and the offline fixture. No confirmation here.
pub(in crate::log_sync::personal) async fn stage_next(
    ctx: &Ctx<'_>,
    cursor: BundleCursor,
    local_seq: u64,
    target: &StageTarget<'_>,
) -> Result<Option<PreparedBundle>, String> {
    if cursor.database != ctx.database
        || cursor.signer != ctx.identity.signer
        || cursor.stream != ctx.identity.stream
    {
        return Err("direct R2 upload requires this device's enrolled stream".into());
    }

    let prepared = if let Some(held) = PendingBundle::resume_at(
        target.journal,
        target.owner,
        target.prefix,
        target.generation,
        target.read_key,
        cursor,
    )? {
        held
    } else {
        if local_seq.checked_add(1) != Some(cursor.next_mutation_seq) {
            return Err(
                "the direct R2 file cursor does not follow the native upload position".into(),
            );
        }
        let Some(batch) = next_batch(ctx).await? else {
            return Ok(None);
        };
        let entries: Vec<_> = batch.entries.iter().collect();
        PendingBundle::stage_at(
            target.journal,
            target.owner,
            target.prefix,
            target.generation,
            target.read_key,
            cursor,
            &entries,
        )?
    };
    Ok(Some(prepared))
}

async fn confirm_admitted(
    ctx: &Ctx<'_>,
    last: &mutation_log::SignedEntry,
    before: u64,
    through: u64,
) -> Result<(), String> {
    // Head first, like the legacy spool, so a crash can repeat confirmation.
    commit_head(ctx, last).await?;
    if !ctx
        .own_head()
        .await?
        .is_some_and(|head| head.seq == through && head.hash == last.id().to_hex())
    {
        return Err("native head could not confirm the admitted direct R2 file".into());
    }
    confirm(
        ctx,
        before,
        UploadPosition {
            seq: through,
            spool_through: through,
        },
    )
    .await
}
