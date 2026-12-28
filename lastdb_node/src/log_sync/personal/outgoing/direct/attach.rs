//! Upload spool attachments on the existing B2 blob route before a direct-R2 put.

use std::collections::HashSet;

use mutation_log::SignedEntry;

use super::super::{next_batch, Batch, Ctx};
use crate::log_sync::direct_r2::PreparedBundle;
use crate::log_sync::relay::RelayClient;
use crate::log_sync::send::{self, UploadFile};

/// Put every sealed file named by `prepared` onto B2 through the explicit relay.
///
/// The spool still holds those files until [`super::confirm_admitted`] retires them.
/// A resume with `spool_retired` means that confirmation already happened (and the
/// prior attempt put these attachments first), so rebuild is skipped.
pub(super) async fn publish_bundle_files(
    ctx: &Ctx<'_>,
    relay: &str,
    prepared: &PreparedBundle,
    spool_retired: bool,
) -> Result<(), String> {
    if !prepared
        .decoded
        .entries
        .iter()
        .any(|entry| matches!(entry, SignedEntry::Data { body, .. } if body.file.is_some()))
    {
        return Ok(());
    }
    if spool_retired {
        return Ok(());
    }
    let client = RelayClient::for_host(ctx.host, relay)?;
    let batch = next_batch(ctx, &[])
        .await
        .map_err(|(error, _)| error)?
        .ok_or_else(|| "direct R2 attachment spool is empty".to_owned())?;
    covers_prepared(&batch, prepared)?;
    put_files(ctx, &client, &batch).await
}

/// Put the attachments of `batch` on the attachment relay, and check that it holds each.
pub(super) async fn put_files(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    batch: &Batch,
) -> Result<(), String> {
    let sources =
        super::super::super::attachment_name::stage(ctx, batch, client.uses_named_files()).await?;
    let files: Vec<UploadFile<'_>> = sources.iter().map(|source| source.upload()).collect();
    // Put twice, as the relay sender does, so a concurrent sweep cannot drop a
    // fresh object before the bundle that names it is durable on R2.
    send::put_attachment_files(client, &ctx.database_id, &files).await?;
    send::put_attachment_files(client, &ctx.database_id, &files).await?;
    let confirmed: HashSet<String> = sources.iter().filter_map(|s| s.name.clone()).collect();
    for source in &sources {
        if source.name.is_some() {
            client
                .check_attachment(&ctx.database_id, &source.file.sha256, source.file.bytes)
                .await?;
        }
    }
    if !sources.is_empty() {
        super::super::super::attachment_cache::sent(ctx, batch, &sources, confirmed).await?;
    }
    Ok(())
}

fn covers_prepared(batch: &Batch, prepared: &PreparedBundle) -> Result<(), String> {
    for entry in &prepared.decoded.entries {
        let SignedEntry::Data { body, .. } = entry else {
            continue;
        };
        let Some(digest) = body.file.as_ref().map(mutation_log::Hex32::to_hex) else {
            continue;
        };
        if !batch.files.iter().any(|file| file.sha256 == digest) {
            return Err("direct R2 spool is missing an attachment named by the staged file".into());
        }
        if !batch
            .entries
            .iter()
            .any(|held| held.id() == entry.id() && held.header().seq == entry.header().seq)
        {
            return Err("direct R2 spool no longer holds the staged attachment entry".into());
        }
    }
    Ok(())
}
