//! Read, verify and apply other devices' signed relay streams to durable replay heads.

use std::path::PathBuf;

use crate::log_sync::stream_reader::StreamReader;

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::{SignedEntry, StreamKind};

use super::pull_streams::required;
use super::verify::{self, Verdict};
use super::{apply, cited, hold, incoming_kinds, member_streams, versions, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

mod check_ahead;
pub(in crate::log_sync) use check_ahead::{check_log_file, Checked, CHECKS};
mod chunked_fetch;
pub(super) use chunked_fetch::CHUNK_DIR;
mod data;
pub(in crate::log_sync) mod direct;
mod file;
mod gap;
mod merge;
mod own;
mod read_ahead;
pub(super) use super::pull_streams::pull_streams;
use data::{apply_data, DataStep};
use gap::ReadFailure;
pub(super) use gap::{Gap, Probe};
pub(super) use own::{apply_spooled, reads_behind};

/// What one run applied.
#[derive(Default)]
pub(super) struct Applied {
    pub(super) entries: u64,
    pub(super) through: u64,
    pub(super) tip: u64,
    pub(super) streams: usize,
    waited: bool,
    paused_earlier: bool,
    deferred: bool,
    pub(super) held: Vec<hold::Held>,
    pub(super) seen: versions::Seen,
    pub(super) listing_complete: bool,
}

impl Applied {
    /// Whether an owner stream waits at an unknown entry, stopping all later database entries.
    pub(super) fn database_held(&self) -> bool {
        hold::pauses_writes(&self.held).is_some()
    }

    /// True when the read found nothing to apply and nothing that waits.
    pub(super) fn settled(&self) -> bool {
        self.entries == 0 && !self.waited && !self.deferred && self.held.is_empty()
    }
}

/// The most listings of one turn.
const PASSES: usize = 4;

/// One stream being read.
struct Cursor {
    reader: StreamReader,
    name: String,
    head: Option<ReplayStreamHead>,
    /// A spooled entry's sealed file; relay entries fetch theirs (`apply_spooled`).
    spooled: Option<PathBuf>,
    /// Files of the page being applied, which the relay said it holds ([`check_ahead::check_files`]).
    checked: Checked,
}

/// Apply one pass of streams; `own` includes this device after another device's snapshot restore.
async fn run(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    own: bool,
) -> Result<Applied, ReadFailure> {
    file::clear_orphaned_incoming(ctx);
    // This device's own entries are in its store already, with their rows: a
    // member's proposal leaves its cited stub in the commit that signs it.
    let others: Vec<&RelayStream> = streams
        .iter()
        .filter(|stream| required(ctx, stream, own))
        .collect();
    let names: Vec<String> = others.iter().map(|stream| stream.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    let mut applied = Applied {
        streams: others.len(),
        ..Applied::default()
    };
    let mut cursors = Vec::new();
    for ((stream, name), head) in others.iter().zip(names).zip(heads) {
        if let Some(held) = &head {
            if held.paused {
                continue;
            }
            if held.seq == stream.head_seq && held.hash != stream.head_entry_id {
                return Err(ReadFailure::Other(
                    format!(
                        "the relay's entry {} of a stream differs from the applied one",
                        held.seq
                    )
                    .into(),
                ));
            }
            applied.tip = applied.tip.max(held.seq);
        }
        let held = head.as_ref().map_or(0, |held| held.seq);
        if stream.head_seq > held {
            cursors.push(Cursor {
                reader: StreamReader::new(
                    &stream.writer,
                    &stream.stream,
                    held + 1,
                    Some(stream.head_seq),
                ),
                name,
                head,
                spooled: None,
                checked: check_ahead::Checked::default(),
            });
        }
    }
    merge::apply(ctx, client, &mut cursors, &mut applied).await?;
    Ok(applied)
}

type ReceiveResult = Result<
    (
        Vec<RelayStream>,
        Result<Applied, crate::log_sync::relay::CallError>,
    ),
    crate::log_sync::relay::CallError,
>;

/// Apply owner and granted-member streams, retaining the listing even when their read fails.
/// `Err` means no listing arrived or a missing range could not be verified.
#[inline(never)]
pub(super) fn receive<'a>(
    ctx: &'a Ctx<'_>,
    client: &'a RelayClient,
    own: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ReceiveResult> + Send + 'a>> {
    Box::pin(receive_inner(ctx, client, own, None))
}

/// A fresh restore may retry in a new staging directory when a signed
/// snapshot covers the exact range that went missing during replay.
pub(super) async fn receive_for_restore(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    covered: &mut Option<(String, u64)>,
) -> ReceiveResult {
    *covered = None;
    let (streams, applied) = Box::pin(receive_inner(ctx, client, false, Some(covered))).await?;
    let applied = match applied {
        Ok(applied) if applied.deferred => {
            Err("a member file remained deferred; the fresh restore is incomplete".into())
        }
        applied => applied,
    };
    Ok((streams, applied))
}

async fn receive_inner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    own: bool,
    covered: Option<&mut Option<(String, u64)>>,
) -> ReceiveResult {
    let mut total = Applied::default();
    let mut streams: Option<Vec<RelayStream>> = None;
    for _ in 0..PASSES {
        let listed = match member_streams::list(ctx, client).await {
            Ok(listed) => listed,
            Err(error) => {
                return match streams {
                    Some(streams) => Ok((streams, Err(error))),
                    None => Err(error),
                }
            }
        };
        let pass = match Box::pin(run(ctx, client, &listed.streams, own)).await {
            Ok(pass) => pass,
            Err(ReadFailure::Other(error)) => return Ok((listed.streams, Err(error))),
            Err(ReadFailure::Missing(gap)) => {
                // Never send, sweep or restart based on an unverified gap.
                gap.require_snapshot(ctx, client).await?;
                if let Some(position) = covered {
                    *position = Some(gap.position());
                }
                return Ok((listed.streams, Err(gap.behind().into())));
            }
        };
        streams = Some(listed.streams);
        total.entries += pass.entries;
        total.through = total.through.max(pass.through);
        total.tip = total.tip.max(pass.tip);
        total.streams = pass.streams;
        total.waited = pass.waited;
        total.deferred = if pass.database_held() {
            total.deferred || pass.deferred
        } else {
            pass.deferred
        };
        for one in pass.held {
            if !total.held.iter().any(|held| held.stream == one.stream) {
                total.held.push(one);
            }
        }
        versions::merge(&mut total.seen, pass.seen);
        if total.database_held() {
            total.listing_complete = true;
            break;
        }
        // Another pass helps only when this pass made progress (applied an entry or learned a
        // new member from a grant) and either an entry waited or new members need listing.
        let new_members = member_streams::members(ctx).await? != listed.members;
        let relist = new_members || (pass.waited && pass.entries > 0);
        if !relist {
            total.listing_complete = true;
            break;
        }
    }
    Ok((streams.unwrap_or_default(), Ok(total)))
}

/// Verify and apply one entry. `false` when it waits for an entry or schema not held yet.
async fn apply_entry(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    cursor: &mut Cursor,
    entry: &SignedEntry,
    applied: &mut Applied,
) -> Result<bool, ReadFailure> {
    let head = cursor.head.as_ref().map(super::chain_head).transpose()?;
    let (writer, device) = (&cursor.reader.writer, &cursor.reader.device);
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
                DataStep::Deferred => {
                    applied.deferred = true;
                    if cursor.reader.writer == ctx.owner_hex {
                        applied.paused_earlier = true;
                    }
                    return Ok(true);
                }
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
    applied.entries += 1;
    applied.through = applied.through.max(header.seq);
    applied.tip = applied.tip.max(header.seq);
    cursor.head = Some(next);
    Ok(true)
}

/// Keep an entry that verifies and that this build does not understand, and stop its stream at
/// it for this turn. No mark is written: the next turn reads the stream from the same head row
/// and decides again, so a build that understands the entry applies it and reads on.
async fn wait_at(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    entry: &SignedEntry,
    unknown: String,
    applied: &mut Applied,
) -> Result<(), String> {
    let database = cursor.reader.writer == ctx.owner_hex;
    tracing::info!(
        target: "lastdbd::log_sync",
        stream = %cursor.name,
        seq = entry.header().seq,
        %unknown,
        database,
        "a stream waits at an entry this LastDB does not understand; upgrade LastDB"
    );
    cursor.reader.stop();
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
    cursor.reader.stop();
    Ok(())
}
