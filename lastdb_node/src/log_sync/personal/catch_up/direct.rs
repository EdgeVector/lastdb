//! A received database that leaves the relay log for Direct Sync takes the owner's newest
//! snapshot in place of its store, and keeps its own stream as a catch-up does.
//!
//! The relay log does not reach the owner any more, and the snapshot can hold entries that were
//! on no relay. So the old store cannot read on, and the entries this device signed after the
//! last one in the snapshot are those the owner still lacks. The mark and the kept folder are
//! those of the catch-up: from `replacing` on, the kept stream is the truth and the store is
//! not, whatever it holds.

use std::time::Duration;

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::storage::disk_backup::accepted::OwnStream;
use mutation_log::SignedEntry;

use super::super::snapshot_manifest as manifest;
use super::super::snapshot_state::file_of;
use super::super::{incoming, Ctx};
use super::keep::keep;
use super::mark::{
    clear, entry_path, now_ms, own_stream, read_mark, write_mark, Mark, Own, Unsent, KEPT,
};
use super::replace::restore_rows;
use super::RETRY;
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::log_sync::stream_reader::StreamReader;
use crate::profile::private_fs as disk;

/// Why the last try kept the old store, until it is time for the next one.
pub(in crate::log_sync) fn refused(host: &Host, id: &str) -> Result<Option<String>, String> {
    Ok(match read_mark(&host.home, id)? {
        Some(Mark::Behind {
            cause: Some(cause),
            at_ms,
        }) if Duration::from_millis(now_ms().saturating_sub(at_ms)) < RETRY => Some(cause),
        _ => None,
    })
}

/// The change cannot go on, and the node keeps the store it has.
pub(in crate::log_sync) fn refuse(host: &Host, id: &str, cause: &str) -> Result<(), String> {
    let mark = Mark::Behind {
        cause: Some(cause.to_owned()),
        at_ms: now_ms(),
    };
    write_mark(host, id, &mark)
}

/// Whether a change began and its snapshot is not adopted yet.
pub(in crate::log_sync) fn has_begun(host: &Host, id: &str) -> Result<bool, String> {
    super::is_replacing(&host.home, id)
}

/// Mark the change of a database that has no store to keep anything of.
pub(in crate::log_sync) fn keep_nothing(host: &Host, id: &str) -> Result<(), String> {
    replacing(host, id, None)
}

fn replacing(host: &Host, id: &str, own: Option<Own>) -> Result<(), String> {
    let mark = Mark::Replacing {
        own,
        base: None,
        creation: None,
    };
    write_mark(host, id, &mark)
}

/// Keep what this device signed after `covered`, the last of its entries in the snapshot, then
/// mark the change. The relay gave some of them a receipt that the owner never read: the
/// spool holds these no more, so they are read back from the relay.
///
/// # Errors
/// The store and the snapshot disagree about the stream, or the relay lacks such an entry.
pub(in crate::log_sync) async fn keep_own(
    ctx: &Ctx<'_>,
    covered: Option<&ReplayStreamHead>,
    client: &RelayClient,
) -> Result<(), String> {
    let id = ctx.database_id.as_str();
    let through = covered.map_or(0, |head| head.seq);
    let acked = ctx.runtime.accepted_status().acked;
    let lost = if through < acked {
        read_back(ctx, client, covered, acked).await?
    } else {
        Vec::new()
    };
    let known = match covered {
        Some(head) if through >= acked => Some(head.clone()),
        _ => ctx.own_head().await?,
    };
    let known = RelayStream {
        writer: ctx.node_hex.clone(),
        stream: ctx.device_hex.clone(),
        head_seq: through.max(acked),
        head_entry_id: known.map(|head| head.hash).unwrap_or_default(),
    };
    let mut own = keep(ctx, Some(&known)).await?;
    if let Some(own) = &mut own {
        let dir = file_of(&ctx.host.home, id, KEPT);
        own.sent = through;
        own.unsent.retain(|entry| entry.seq > through);
        let mut unsent = Vec::with_capacity(lost.len() + own.unsent.len());
        for entry in &lost {
            let seq = entry.header().seq;
            disk::write_private(&entry_path(&dir, seq), entry.frame())
                .map_err(|error| format!("an entry from the relay cannot be kept: {error}"))?;
            unsent.push(Unsent { seq, file: None });
        }
        unsent.append(&mut own.unsent);
        own.unsent = unsent;
    }
    replacing(ctx.host, id, own)
}

/// This device's entries after `covered` through `acked`, from the relay.
async fn read_back(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    covered: Option<&ReplayStreamHead>,
    acked: u64,
) -> Result<Vec<SignedEntry>, String> {
    let first = covered.map_or(0, |head| head.seq) + 1;
    let missing = |why: &str| {
        format!(
            "the owner's snapshot lacks the entries {first} to {acked} of this device, and the \
             relay does not give them back: {why}"
        )
    };
    let mut reader = StreamReader::new(&ctx.node_hex, &ctx.device_hex, first, Some(acked));
    let mut entries: Vec<SignedEntry> = Vec::new();
    while first + entries.len() as u64 <= acked {
        reader
            .fill(&ctx.database_id, client)
            .await
            .map_err(|error| missing(&String::from(error)))?;
        let entry = reader.pop().ok_or_else(|| missing("its log ends"))?;
        if matches!(&entry, SignedEntry::Data { body, .. } if body.file.is_some()) {
            return Err(missing("one of them has an attachment"));
        }
        let before = match entries.last() {
            Some(last) => Some(last.id().to_hex()),
            None => covered.map(|head| head.hash.clone()),
        };
        if before.is_some_and(|before| before != entry.header().prev.to_hex()) {
            return Err(missing("they do not follow the snapshot"));
        }
        entries.push(entry);
    }
    Ok(entries)
}

/// The kept stream, for the adoption of the snapshot.
pub(in crate::log_sync) fn kept(host: &Host, id: &str) -> Result<Option<OwnStream>, String> {
    match read_mark(&host.home, id)? {
        Some(Mark::Replacing { own: Some(own), .. }) => {
            own_stream(&own, &file_of(&host.home, id, KEPT)).map(Some)
        }
        _ => Ok(None),
    }
}

/// The store holds the snapshot and the kept stream: end the change. What the unsent entries
/// wrote is not in the store yet ([`apply_kept`]).
pub(in crate::log_sync) async fn adopted(ctx: &Ctx<'_>) -> Result<(), String> {
    let (host, id) = (ctx.host, ctx.database_id.as_str());
    let Some(Mark::Replacing { own: Some(own), .. }) = read_mark(&host.home, id)? else {
        return clear(host, id);
    };
    restore_rows(ctx, own.mine).await?;
    let through = own.head.seq;
    write_mark(host, id, &Mark::Applying { through })?;
    let _ = manifest::remove_tree(&file_of(&host.home, id, KEPT));
    Ok(())
}

/// Whether the kept entries still have to be applied.
pub(in crate::log_sync) fn has_kept(host: &Host, id: &str) -> Result<bool, String> {
    Ok(matches!(
        read_mark(&host.home, id)?,
        Some(Mark::Applying { .. })
    ))
}

/// Apply the kept entries from the spool. Call it after the other writers were read, whose
/// entries they can cite.
pub(in crate::log_sync) async fn apply_kept(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<(), String> {
    let id = ctx.database_id.as_str();
    if let Some(Mark::Applying { through }) = read_mark(&ctx.host.home, id)? {
        incoming::apply_spooled(ctx, client, through).await?;
        clear(ctx.host, id)?;
    }
    Ok(())
}
