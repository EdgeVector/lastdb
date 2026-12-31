//! Verify and apply the signed streams of other devices, up to durable replay heads.

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::{SignedEntry, StreamKind};

use super::verify::{self, Verdict};
use super::{apply, cited, hold, incoming_kinds, versions, Ctx};
use crate::log_sync::relay::RelayClient;

mod check_ahead;
pub(in crate::log_sync) use check_ahead::{check_log_file, Checked, CHECKS};
mod chunked_fetch;
pub(super) use chunked_fetch::CHUNK_DIR;
mod data;
pub(in crate::log_sync) mod direct;
mod file;
mod merge;
use data::{apply_data, DataStep};

/// What one run applied.
#[derive(Default)]
struct Applied {
    /// An earlier entry of the owner waits, so a missing schema can still come.
    paused_earlier: bool,
    held: Vec<hold::Held>,
    seen: versions::Seen,
}

/// One stream being applied.
struct Cursor {
    writer: String,
    device: String,
    name: String,
    head: Option<ReplayStreamHead>,
    /// The files of the entries that the relay said it holds ([`check_ahead`]).
    checked: Checked,
}

/// Verify and apply one entry. `false` when it waits for an entry or schema not held yet.
async fn apply_entry(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    cursor: &mut Cursor,
    entry: &SignedEntry,
    applied: &mut Applied,
) -> Result<bool, String> {
    let head = cursor.head.as_ref().map(super::chain_head).transpose()?;
    let (writer, device) = (&cursor.writer, &cursor.device);
    let cites = cited::load(ctx, &entry.header().seen).await?;
    let hash = match verify::check(ctx, writer, device, head, entry, &cites)? {
        Verdict::Next { hash } => hash,
        Verdict::Refused(reason) => {
            pause(ctx, cursor, &reason).await?;
            return Ok(true);
        }
        Verdict::Wait => return Ok(false),
        Verdict::NotUnderstood(label) => {
            wait_at(ctx, cursor, entry, label, applied).await?;
            return Ok(true);
        }
    };
    if let Some(wrapper) = hold::unknown_wrapper(entry) {
        wait_at(ctx, cursor, entry, wrapper, applied).await?;
        return Ok(true);
    }
    let header = entry.header();
    let next = apply::head_of(header, &hash);
    let rows = incoming_kinds::rows(ctx, entry, &hash, &cites)?;
    match entry {
        SignedEntry::Data { body: data, .. } if data.stream == StreamKind::Direct => {
            // An accepted proposal is named by its entry id; the cited proposal names its signer.
            let accepted = data.incorporated_from.and_then(|id| cites.get(&id));
            let proposer = accepted.filter(|m| m.proposal).map(|m| m.position.signer);
            match apply_data(
                ctx,
                client,
                cursor,
                (header, data, proposer),
                &next,
                (&rows, applied.paused_earlier),
            )
            .await?
            {
                DataStep::Applied => {}
                DataStep::Stopped => return Ok(true),
                DataStep::Wait => return Ok(false),
                DataStep::NotUnderstood(kind) => {
                    wait_at(ctx, cursor, entry, kind, applied).await?;
                    return Ok(true);
                }
            }
        }
        _ => apply::at_head(ctx, &cursor.name, &next, header, &rows).await?,
    }
    versions::see(&mut applied.seen, &cursor.name, entry);
    cursor.head = Some(next);
    Ok(true)
}

/// Keep an entry that verifies and that this build does not understand. Its stream stops at it
/// for this turn. No mark is written: the next turn reads the stream from the same head row
/// and decides again, so a build that understands the entry applies it and reads on.
async fn wait_at(
    ctx: &Ctx<'_>,
    cursor: &Cursor,
    entry: &SignedEntry,
    unknown: String,
    applied: &mut Applied,
) -> Result<(), String> {
    let database = cursor.writer == ctx.owner_hex;
    tracing::info!(
        target: "lastdbd::log_sync",
        stream = %cursor.name,
        seq = entry.header().seq,
        %unknown,
        database,
        "a stream waits at an entry this LastDB does not understand; upgrade LastDB"
    );
    versions::see(&mut applied.seen, &cursor.name, entry);
    applied.held.push(hold::Held {
        unknown,
        stream: cursor.name.clone(),
        seq: entry.header().seq,
        database,
        needs: entry.needs_newer(),
    });
    // Stop signing as soon as we see an owner frame, even if saving it fails.
    if database {
        hold::note(ctx, &applied.held, false);
    }
    hold::keep(ctx, &cursor.name, entry).await
}

/// Mark a stream that carried an entry that is damage: one of a known label that is not valid.
/// It is never read again. An entry this build does not understand is not damage (`wait_at`).
async fn pause(ctx: &Ctx<'_>, cursor: &mut Cursor, reason: &str) -> Result<(), String> {
    tracing::warn!(
        target: "lastdbd::log_sync",
        stream = %cursor.name,
        reason,
        "a device stream carried an invalid entry and is paused"
    );
    let paused = ReplayStreamHead {
        paused: true,
        ..cursor.head.clone().unwrap_or(ReplayStreamHead {
            seq: 0,
            hash: mutation_log::Hex32::ZERO.to_hex(),
            time_ms: 0,
            paused: false,
        })
    };
    ctx.store
        .mutation_manager()
        .set_replay_stream_head(&cursor.name, &paused)
        .await
        .map_err(|error| format!("a paused stream could not be recorded: {error}"))?;
    cursor.head = Some(paused);
    Ok(())
}
