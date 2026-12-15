//! A frame this build does not understand: the node keeps it, and its stream waits at it.
//!
//! A newer LastDB may write what this build does not know: a frame of a new label, a frame of
//! a known label that says it needs a newer LastDB (`needs` in its header), a sealed body in a
//! new wrapper, or sealed content of a new kind. When the frame says which LastDB it needs, the
//! status, the refusal of a write and `lastdb status` name that version and this one. The signature of such a frame
//! verified and its chain link holds, so it is not damage. The node keeps its exact bytes in
//! the row `share/held/<stream>` and applies nothing at or after it on that stream. On a stream
//! of the owner the whole database waits: nothing later of any stream is applied, and the node
//! publishes no snapshot and sends no trim, and this device refuses every local write to the
//! database ([`write_refusal`]): a change signed here would follow one this build could not
//! read. Reads go on, and what the spool already holds is still sent. On a member's stream
//! only that stream waits, and local writes go on.
//!
//! Nothing marks the stream. The wait is recomputed ([`held`]) from the kept frames: a stream
//! waits while the frame after its head row is one this build does not understand. A build
//! that understands it finds no wait, reads on from the head row and applies the frame; the
//! kept row is then behind the head row and is removed. There is no repair step.

use fold_db::crypto::unified;
use fold_db::fold_db_core::mutation_manager::{LogRow, SIGNED_FRAME_PAGE};
use mutation_log::{SealOpener, SignedEntry, StreamKind};

use super::database::held_birth;
use super::snapshot_state::{RECLAIM, SNAPSHOT};
use super::{body, outgoing, snapshot_erase, Ctx, SyncDatabase};
use crate::host::Host;

const HELD: &str = disk_format::kv::SIGNED_LOG_SHARE_HELD_PREFIX;

/// One stream that waits at a frame this build does not understand.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::log_sync) struct Held {
    /// What this build does not know: a label, a seal wrapper byte or a content kind.
    pub(in crate::log_sync) unknown: String,
    /// The head-row name of the stream: `<signer>:<stream>`.
    pub(in crate::log_sync) stream: String,
    /// The sequence number of the frame.
    pub(in crate::log_sync) seq: u64,
    /// True on a stream of the owner: the whole database waits.
    pub(in crate::log_sync) database: bool,
    /// The LastDB version the frame says it needs, when that is newer than this build.
    pub(in crate::log_sync) needs: Option<mutation_log::Version>,
}

impl Held {
    /// What the stream waits at and why, as one clause of an upgrade message.
    pub(in crate::log_sync) fn what(&self) -> String {
        what(&self.unknown, self.needs)
    }
}

/// What a stream waits at and why, as one clause: the name this build does not understand, and
/// the LastDB version its frame needs beside this build's version when the frame says one.
/// This is the one place the upgrade message is worded.
fn what(unknown: &str, needs: Option<mutation_log::Version>) -> String {
    match needs {
        Some(needs) => format!(
            "`{unknown}`, which needs LastDB {needs} or newer; this is {}",
            mutation_log::THIS_BUILD
        ),
        None => format!("`{unknown}`, which this LastDB does not understand"),
    }
}

/// The wrapper of the sealed body of `entry` when this build does not open it: `seal wrapper
/// 0x..`. `None` for an entry with no sealed body, and for an empty one, which is damage.
pub(super) fn unknown_wrapper(entry: &SignedEntry) -> Option<String> {
    let SignedEntry::Data { body, .. } = entry else {
        return None;
    };
    // The wrapper and where it lies are defined beside the seal itself.
    let wrapper = match body.stream {
        StreamKind::Direct => unified::unknown_wrapper(&body.payload),
        StreamKind::Proposal => unified::unknown_wrapper_to_key(&body.payload),
    }?;
    Some(format!("seal wrapper 0x{wrapper:02x}"))
}

/// What this build does not understand of `entry`, if anything: its label, the wrapper of its
/// sealed body, or the kind of its sealed content. An entry that does not open or does not
/// parse is not named here: that is damage, and the reader of the stream judges it.
pub(super) fn unknown(ctx: &Ctx<'_>, entry: &SignedEntry) -> Option<String> {
    if let Some(label) = entry.not_understood_label() {
        return Some(label.to_owned());
    }
    if let Some(wrapper) = unknown_wrapper(entry) {
        return Some(wrapper);
    }
    let SignedEntry::Data { header, body: data } = entry else {
        return None;
    };
    if data.stream != StreamKind::Direct {
        return None;
    }
    let plain = ctx.sealer.open(header, &data.payload)?;
    let accepted = body::parse(&plain).ok()?;
    body::unknown_kind(&accepted).map(named_kind)
}

/// The name the status gives a content kind this build does not know.
pub(super) fn named_kind(kind: &str) -> String {
    format!("content kind {kind}")
}

fn key(stream: &str) -> String {
    format!("{HELD}{stream}")
}

/// Keep the exact frame after the head of `stream` so the pause survives an offline restart.
pub(super) async fn keep(ctx: &Ctx<'_>, stream: &str, entry: &SignedEntry) -> Result<(), String> {
    let manager = ctx.store.mutation_manager();
    let key = key(stream);
    let kept = manager
        .signed_log_row(&key)
        .await
        .map_err(|error| format!("a kept frame could not be read: {error}"))?;
    if kept.as_deref() == Some(entry.frame()) {
        return Ok(());
    }
    let row = LogRow {
        key,
        value: Some(entry.frame().to_vec()),
    };
    manager
        .stage_signed_log_rows(&[row])
        .await
        .map_err(|error| format!("the frame of {stream} could not be kept: {error}"))
}

/// The streams of the database that wait, recomputed from the kept frames and the head rows.
/// A kept frame at or below its head row was applied by a build that understands it: its row
/// is removed here.
pub(in crate::log_sync) async fn held(ctx: &Ctx<'_>) -> Result<Vec<Held>, String> {
    let (found, passed) = scan(ctx).await?;
    if !passed.is_empty() {
        let rows: Vec<LogRow> = passed
            .into_iter()
            .map(|key| LogRow { key, value: None })
            .collect();
        ctx.store
            .mutation_manager()
            .stage_signed_log_rows(&rows)
            .await
            .map_err(|error| format!("a kept frame could not be removed: {error}"))?;
    }
    Ok(found)
}

/// Read the kept frames and the head rows: the streams that wait, and the keys of the kept
/// rows a build that understands them has passed. It writes nothing.
async fn scan(ctx: &Ctx<'_>) -> Result<(Vec<Held>, Vec<String>), String> {
    let manager = ctx.store.mutation_manager();
    let mut found = Vec::new();
    let mut passed = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(HELD, after.as_deref(), SIGNED_FRAME_PAGE)
            .await
            .map_err(|error| format!("the kept frames could not be read: {error}"))?;
        let full = page.len() == SIGNED_FRAME_PAGE;
        after = page.last().map(|(key, _)| key.clone());
        if page.is_empty() {
            break;
        }
        scan_page(ctx, page, &mut found, &mut passed).await?;
        if !full {
            break;
        }
    }
    Ok((found, passed))
}

/// Batch the head lookups for this page and release its frame bytes before reading the next.
async fn scan_page(
    ctx: &Ctx<'_>,
    rows: Vec<(String, Vec<u8>)>,
    found: &mut Vec<Held>,
    passed: &mut Vec<String>,
) -> Result<(), String> {
    let names: Vec<String> = rows
        .iter()
        .map(|(key, _)| key.strip_prefix(HELD).unwrap_or(key).to_owned())
        .collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for (((row_key, frame), stream), head) in rows.into_iter().zip(names).zip(heads) {
        let entry = SignedEntry::from_frame(&frame)
            .map_err(|error| format!("the kept frame of {stream} is invalid: {error}"))?;
        let header = entry.header();
        let (at, hash) = head.as_ref().map_or_else(
            || (0, mutation_log::Hex32::ZERO.to_hex()),
            |head| (head.seq, head.hash.clone()),
        );
        if header.writer_seq <= at {
            passed.push(row_key);
            continue;
        }
        let next = header.writer_seq == at + 1 && header.prev_hash.to_hex() == hash;
        let Some(unknown) = unknown(ctx, &entry).filter(|_| next) else {
            continue;
        };
        found.push(Held {
            unknown,
            stream,
            seq: header.writer_seq,
            database: header.node_key == ctx.owner_key(),
            needs: entry.needs_newer(),
        });
    }
    Ok(())
}

/// The wait that makes this device refuse local writes to the database, if one of `held` is
/// such a wait: one on a stream of the owner, which holds the whole database. A wait on a
/// member's stream refuses nothing. This is the one place that rule is written.
pub(in crate::log_sync) fn pauses_writes(held: &[Held]) -> Option<&Held> {
    held.iter().find(|one| one.database)
}

/// Publish the same pause to the author and to status. A failed read may have stopped
/// before saving the owner's frame, so it cannot clear a known owner pause.
pub(super) fn note(ctx: &Ctx<'_>, held: &[Held], complete: bool) {
    if let Some(author) = crate::database_author::of(&ctx.host.home, &ctx.database_id) {
        let pause = pauses_writes(held);
        if !complete && pause.is_none() && author.paused_at().is_some() {
            return;
        }
        author.set_paused(pause.map(Held::what));
    }
    ctx.host
        .cloud_sync
        .record_needs_upgrade(&ctx.database_id, status(held), outgoing::owned(ctx));
}

/// Derive the wait of the database `database_id` from its kept frames, with no relay, and
/// tell its author. A database whose birth this node does not hold keeps no frame.
async fn derive(host: &Host, database_id: &str) -> Result<(), String> {
    let Some(database) = host.databases.get(database_id) else {
        return Ok(());
    };
    let Some(birth) = held_birth(host, &database).await? else {
        return Ok(());
    };
    let target = std::sync::Arc::new(SyncDatabase::of(host, &database, birth)?);
    let ctx = Ctx { host, target };
    let (held, _) = scan(&ctx).await?;
    note(&ctx, &held, true);
    Ok(())
}

/// What this build does not understand and the LastDB it needs ([`Held::what`]), when the
/// database `database_id` waits for a newer
/// LastDB and so refuses local writes on this device; `None` when it takes them. Every local
/// write asks here before it starts. The answer of the last turn is used; before the first
/// turn of this process it is derived from the kept frames, so it holds with no relay in
/// reach. A store with no author keeps no signed log and never waits.
pub(crate) async fn write_refusal(
    host: &Host,
    database_id: &str,
) -> Result<Option<String>, String> {
    let Some(author) = crate::database_author::of(&host.home, database_id) else {
        return Ok(None);
    };
    if author.pause_derived() {
        return Ok(author.paused_at());
    }
    if let Err(error) = Box::pin(derive(host, database_id)).await {
        tracing::warn!(
            target: "lastdbd::log_sync",
            id = %database_id,
            %error,
            "the kept frames of a database could not be read before a write"
        );
        // Leave the answer underived so the next write retries the read.
        return Err("cannot check the database's held frames before a write".to_owned());
    }
    Ok(author.paused_at())
}

/// Derive the wait of every open database when the node starts, before it serves.
pub(in crate::log_sync) async fn derive_at_start(host: &Host) {
    for database in host.databases.all() {
        let _ = write_refusal(host, &database.id).await;
    }
}

/// The wait the status shows: the one that holds the whole database if there is one, else the
/// first, with how many streams wait.
fn status(held: &[Held]) -> Option<lastdb_api::StatusNeedsUpgrade> {
    let shown = pauses_writes(held).or(held.first())?;
    Some(lastdb_api::StatusNeedsUpgrade {
        unknown: shown.unknown.clone(),
        stream: shown.stream.clone(),
        seq: shown.seq,
        database_paused: shown.database,
        streams: held.len() as u64,
        needs: shown.needs.map(|needs| needs.to_string()),
    })
}

/// What a snapshot or sweep request is told while the database waits for a newer LastDB.
fn refusal(what: &str) -> String {
    format!(
        "Upgrade LastDB: this database holds {what}. It publishes no snapshot and sweeps nothing until then."
    )
}

/// A paused database publishes no snapshot. A request that waits for one gets the reason.
pub(super) fn refuse_snapshot(ctx: &Ctx<'_>, what: &str) {
    let home = &ctx.host.home;
    if let Some(Some(nonce)) = snapshot_erase::later_request(home, &ctx.database_id) {
        SNAPSHOT.fail(home, &ctx.database_id, &nonce, &refusal(what));
    }
}

/// No sweep runs while a stream waits at an entry this build does not understand. A request
/// that waits for one gets the reason; a sweep that is due stays due.
pub(super) fn refuse_sweep(ctx: &Ctx<'_>, what: &str) {
    let (home, database_id) = (&ctx.host.home, &ctx.database_id);
    if let Some(nonce) = RECLAIM.waiting(home, database_id) {
        RECLAIM.fail(home, database_id, &nonce, &refusal(what));
    }
}
