//! Save the owner's selected, exact replacement evidence on the relay before
//! trimming. An interrupted owner can disappear permanently. Any other owner
//! must verify the original selection and exclude everything live today.

use std::collections::{BTreeMap, BTreeSet};

use app_identity_crypto::{hex_lower, sign_labeled};
use relay_protocol::snapshot_cleanup::{
    Answer, Candidate, Cleanup, Request, Step, View, PREPARE_BATCH,
};
use sha2::{Digest, Sha256};

use super::{state, Counter, Ctx, HeadAt, Pass, RelayClient, Retirement, Seen};
use crate::profile::endpoints::{environment_for_cloud_api_url, Environment};

use super::SNAPSHOT;
use crate::log_sync::blob_transfer::DROP_BATCH;

/// Bounded `blob.drop` calls per pass (`400` blobs) so a large backlog yields to writes and cuts.
const DROP_CALLS_PER_PASS: usize = 16;

fn enabled(client: &RelayClient) -> bool {
    environment_for_cloud_api_url(&client.base) == Some(Environment::Dev)
}

/// The relay receives no secrets. Only another device with the same owner
/// signing key can reproduce the selection bound to this database incarnation.
fn proof(ctx: &Ctx<'_>, client: &RelayClient, scope: &str, digest: &str) -> String {
    let input = format!(
        "{}\n{}\n{}\n{scope}\n{digest}",
        client.base,
        ctx.database_id,
        ctx.creation_entry_id.to_hex()
    );
    let signed = sign_labeled(
        &client.signing_key,
        relay_protocol::snapshot_cleanup::CLEANUP_LABEL,
        input.as_bytes(),
    );
    hex_lower(&Sha256::digest(signed.as_bytes()))
}

async fn call(ctx: &Ctx<'_>, client: &RelayClient, cleanup: Step) -> Result<Answer, String> {
    client
        .call::<Cleanup>(&Request {
            database_id: ctx.database_id.clone(),
            cleanup,
        })
        .await
}

async fn recover(ctx: &Ctx<'_>, client: &RelayClient) -> Result<BTreeMap<String, String>, String> {
    let mut known = BTreeMap::new();
    let mut after = None;
    for _ in 0..4096 {
        let Answer::Outstanding { files, next } = call(
            ctx,
            client,
            Step::Recover {
                after: after.clone(),
            },
        )
        .await?
        else {
            return Err("unexpected snapshot cleanup inventory answer".into());
        };
        if next
            .as_ref()
            .is_some_and(|id| !relay_protocol::is_hex64(id) || after.as_ref() >= Some(id))
        {
            return Err("invalid snapshot cleanup cursor".into());
        }
        for file in files {
            if !relay_protocol::is_hex64(&file.blob_id)
                || !relay_protocol::is_hex64(&file.view)
                || after.as_ref() >= Some(&file.blob_id)
                || next.as_ref().is_some_and(|last| last < &file.blob_id)
                || proof(ctx, client, &file.view, &file.blob_id) != file.proof
                || known.insert(file.blob_id, file.view).is_some()
                || known.len() > state::MAX_CACHED_DIGESTS
            {
                return Err("unverified previous snapshot cleanup selection".into());
            }
        }
        if next.is_none() {
            return Ok(known);
        }
        after = next;
    }
    Err("incomplete snapshot cleanup inventory".into())
}

/// Counts started from the billable listing. The verified listing is only
/// evidence of physical presence, never a basis for releasing storage.
async fn missing(ctx: &Ctx<'_>, client: &RelayClient, seen: &Seen<'_>) -> Result<usize, String> {
    let physical = client.snapshot_inventory(&ctx.database_id).await?.available;
    let missing = seen
        .listed
        .iter()
        .filter(|(id, len)| seen.needs(id) && physical.get(id.as_str()) != Some(*len))
        .count();
    let absent = seen
        .tail
        .named
        .iter()
        .filter(|digest| !seen.listed.contains_key(*digest))
        .count();
    Ok(missing.saturating_add(absent))
}

/// A fresh head requires a fresh selection before any covered entry goes.
async fn prepare(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    view: &View,
    scope: &str,
    named: &[String],
    prior: &BTreeMap<String, String>,
) -> Result<bool, String> {
    let mut new: Vec<_> = named
        .iter()
        .filter(|digest| prior.get(*digest).map(String::as_str) != Some(scope))
        .collect();
    if new.is_empty() {
        // Re-arm an interrupted view even if another owner completed an
        // earlier page while this inventory was being read.
        new.push(&named[0]);
    }
    for batch in new.chunks(PREPARE_BATCH) {
        let files = batch
            .iter()
            .map(|id| Candidate {
                blob_id: (*id).clone(),
                proof: proof(ctx, client, scope, id),
                view: scope.to_owned(),
            })
            .collect();
        match call(
            ctx,
            client,
            Step::Prepare {
                view: view.clone(),
                files,
            },
        )
        .await?
        {
            Answer::Prepared => {}
            Answer::Changed => return Ok(false),
            _ => return Err("unexpected snapshot cleanup preparation answer".into()),
        }
    }
    Ok(true)
}

/// Returns None when no hosted removal needs staging. Continue the regular
/// trim in that case. Never fall back to an unprepared trim on failure.
pub(super) async fn advance(
    ctx: &Ctx<'_>,
    counter: &mut Counter<'_>,
    seen: &Seen<'_>,
    entry: mutation_log::EntryId,
    heads: &[HeadAt],
    dead: &[String],
    local: &mut Retirement,
) -> Result<Option<Pass>, String> {
    let client = counter.client;
    if !enabled(client) {
        return Ok(None);
    }
    let files = missing(ctx, client, seen).await?;
    if files > 0 {
        return Ok(Some(Pass::Incomplete {
            seq: seen.seq,
            files,
        }));
    }
    let view = view(ctx, entry, seen.seq, heads.to_vec());
    let scope = view
        .id()
        .map_err(|_| "could not encode the snapshot cleanup view")?;
    let prior = recover(ctx, client).await?;
    let mut selected: BTreeSet<_> = dead.iter().cloned().collect();
    for digest in prior.keys() {
        if seen.listed.contains_key(digest) && !seen.needs(digest) {
            selected.insert(digest.clone());
        }
    }
    if selected.len() > state::MAX_CACHED_DIGESTS {
        return Err("snapshot cleanup exceeds the verified inventory limit".into());
    }
    if selected.is_empty() {
        return Ok(None);
    }
    let named: Vec<_> = selected.into_iter().collect();
    if !prepare(ctx, client, &view, &scope, &named, &prior).await? {
        return Ok(Some(Pass::Refused(seen.seq)));
    }
    // The next consistent inventory settles even an answer lost after the
    // billing transaction, or a later batch completed by another owner.
    counter.naming(&named, seen.listed)?;
    match call(ctx, client, Step::Advance { view }).await? {
        Answer::Changed => Ok(Some(Pass::Refused(seen.seq))),
        Answer::Advanced { trim, removed } => {
            if let Some(usage) = &client.usage {
                usage.released(&ctx.database_id, &trim)?;
            }
            if (!trim.done && !removed.is_empty())
                || removed
                    .iter()
                    .any(|digest| named.binary_search(digest).is_err())
            {
                return Err("snapshot cleanup returned an unrequested removal".into());
            }
            local.confirmed(&removed, seen.listed);
            Ok(Some(if trim.done {
                Pass::Dropped
            } else {
                Pass::Again
            }))
        }
        _ => Err("unexpected snapshot cleanup completion answer".into()),
    }
}

fn view(ctx: &Ctx<'_>, entry: mutation_log::EntryId, seq: u64, heads: Vec<HeadAt>) -> View {
    View {
        entry_id: entry.to_hex(),
        snapshot: HeadAt {
            signer: None,
            stream: ctx.snapshot_device_hex.clone(),
            seq,
        },
        heads,
    }
}

pub(super) async fn drop_batches(
    ctx: &Ctx<'_>,
    counter: &mut Counter<'_>,
    seen: &Seen<'_>,
    heads: &[HeadAt],
    dead: &[String],
    local: &mut Retirement,
) -> Result<Pass, String> {
    let (seq, listed) = (seen.seq, seen.listed);
    let at = HeadAt {
        signer: None,
        stream: ctx.snapshot_device_hex.clone(),
        seq,
    };
    for (index, batch) in dead
        .chunks(DROP_BATCH)
        .take(DROP_CALLS_PER_PASS)
        .enumerate()
    {
        if SNAPSHOT.waiting(&ctx.host.home, &ctx.database_id).is_some() {
            return Ok(Pass::Again);
        }
        if index > 0 {
            let status = ctx.runtime.accepted_status();
            if status.head > status.acked {
                return Ok(Pass::Again);
            }
        }
        let had_prior = counter.naming(batch, listed)?;
        let answer = counter
            .client
            .blob_drop(&ctx.database_id, &at, heads, batch)
            .await?;
        let refused = answer.is_none();
        if let Some((dropped, _)) = answer {
            local.accepted(batch, listed, dropped);
        }
        counter.answered(batch, answer, had_prior)?;
        if refused {
            return Ok(Pass::Refused(seq));
        }
    }
    if dead.len() > DROP_CALLS_PER_PASS * DROP_BATCH {
        Ok(Pass::Again)
    } else {
        Ok(Pass::Dropped)
    }
}
