//! Upload spool attachments on the existing B2 blob route before a direct-R2 put.

use std::collections::{HashMap, HashSet};

use lastdb_api::TransferDirection;
use mutation_log::SignedEntry;

use super::super::{next_batch, Batch, Ctx};
use super::attach_progress::{self, Plan};
use crate::log_sync::direct_r2::PreparedBundle;
use crate::log_sync::personal::attachment_name::Transfer;
use crate::log_sync::relay::RelayClient;
use crate::log_sync::send;
use crate::log_sync::transfer_progress;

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
    let batch = next_batch(ctx)
        .await?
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
    let plans = attach_progress::plans(ctx, batch, &sources).await?;
    // Put twice, as the relay sender does, so a concurrent sweep cannot drop a
    // fresh object before the bundle that names it is durable on R2.
    put_with_progress(client, &ctx.database_id, &sources, &plans).await?;
    put_with_progress(client, &ctx.database_id, &sources, &plans).await?;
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

async fn put_with_progress(
    client: &RelayClient,
    database_id: &str,
    sources: &[Transfer],
    plans: &[Plan],
) -> Result<(), String> {
    let by_digest: HashMap<&str, &Plan> = plans
        .iter()
        .flat_map(|plan| {
            plan.digests
                .iter()
                .map(move |digest| (digest.as_str(), plan))
        })
        .collect();
    let mut watches: Vec<_> = plans
        .iter()
        .map(|plan| {
            transfer_progress::Watch::start(
                &plan.sha,
                TransferDirection::Up,
                plan.bytes_total,
                plan.chunks_total,
            )
        })
        .collect();
    let index_by_sha: HashMap<&str, usize> = plans
        .iter()
        .enumerate()
        .map(|(index, plan)| (plan.sha.as_str(), index))
        .collect();
    let mut base: HashMap<&str, u64> = plans.iter().map(|plan| (plan.sha.as_str(), 0)).collect();
    let result = async {
        for source in sources {
            let plan = by_digest.get(source.file.sha256.as_str());
            let sha = plan.map(|plan| plan.sha.as_str());
            let upload = source.upload();
            let put = async { send::put_attachment_files(client, database_id, &[upload]).await };
            let outcome = match sha {
                Some(sha) => {
                    let start = *base.get(sha).unwrap_or(&0);
                    let index = *index_by_sha
                        .get(sha)
                        .ok_or_else(|| "missing transfer progress watch".to_owned())?;
                    watches[index]
                        .scope(async {
                            transfer_progress::begin_blob(start);
                            put.await?;
                            let next = base
                                .get(sha)
                                .copied()
                                .unwrap_or(0)
                                .saturating_add(source.file.bytes);
                            base.insert(sha, next);
                            transfer_progress::chunk_done();
                            Ok::<(), String>(())
                        })
                        .await
                }
                None => put.await,
            };
            outcome?;
        }
        Ok::<(), String>(())
    }
    .await;
    for watch in &mut watches {
        watch.end(result.is_ok());
    }
    result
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
