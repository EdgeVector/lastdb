//! Retire the existing accepted spool only after the exact direct-R2 receipt.

use std::path::Path;

use fold_db::storage::disk_backup::accepted::UploadPosition;
use relay_protocol::r2_sync::{BundleCursor, WriteTarget};

use super::{commit_head, confirm, next_batch, position, Ctx};
use crate::log_sync::direct_r2::{DirectWriter, PendingBundle, PreparedBundle, WriteOutcome};

/// An isolated owner upload with an explicit file cursor and durable journal.
pub(in crate::log_sync::personal) struct DirectUpload<'a> {
    pub(in crate::log_sync::personal) writer: &'a DirectWriter,
    pub(in crate::log_sync::personal) journal: &'a Path,
    pub(in crate::log_sync::personal) owner: &'a str,
    pub(in crate::log_sync::personal) generation: &'a str,
    pub(in crate::log_sync::personal) read_key: &'a [u8; 32],
}

impl DirectUpload<'_> {
    /// Return the fully confirmed file; persist its next index before retiring its journal.
    pub(in crate::log_sync::personal) async fn publish_next(
        &self,
        ctx: &Ctx<'_>,
        cursor: BundleCursor,
    ) -> Result<Option<PreparedBundle>, String> {
        if ctx.node_hex != ctx.owner_hex
            || cursor.database != ctx.database
            || cursor.signer != ctx.identity.signer
            || cursor.stream != ctx.identity.stream
        {
            return Err("direct R2 upload requires the configured owner stream".into());
        }
        let local = position(ctx).await?;
        let prepared = if let Some(held) = PendingBundle::resume(
            self.journal,
            self.owner,
            self.generation,
            self.read_key,
            cursor,
        )? {
            held
        } else {
            if local.seq.checked_add(1) != Some(cursor.next_mutation_seq) {
                return Err(
                    "the direct R2 file cursor does not follow the native upload position".into(),
                );
            }
            let Some(batch) = next_batch(ctx, &[]).await.map_err(|(error, _)| error)? else {
                return Ok(None);
            };
            // The DEV transport does not implicitly move legacy attachment objects.
            if !batch.files.is_empty() {
                return Err("direct R2 owner proof does not yet admit attached files".into());
            }
            let entries: Vec<_> = batch.entries.iter().collect();
            PendingBundle::stage(
                self.journal,
                self.owner,
                self.generation,
                self.read_key,
                cursor,
                &entries,
            )?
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
        let target = WriteTarget::Bundle {
            database_id: ctx.database_id.clone(),
            generation: self.generation.to_owned(),
            stream: cursor.stream.to_hex(),
            bundle_index: cursor.next_bundle_index,
        };
        match self.writer.put_bundle(target, &prepared).await? {
            WriteOutcome::Committed(_) => {}
            WriteOutcome::Pending => {
                return Err(
                    "direct R2 upload not yet confirmed; retry the same staged file".into(),
                );
            }
            WriteOutcome::CloneConflict => {
                return Err(
                    "another object occupies the direct R2 file; staged work preserved".into(),
                );
            }
        }
        if local.seq == before {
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
            .await?;
        }
        Ok(Some(prepared))
    }
}
