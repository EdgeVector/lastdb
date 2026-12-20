//! What a sweep keeps on disk beside the snapshot record.
//!
//! `sweep-due.json` says that a trim and sweep are due for one snapshot. The snapshot lane
//! writes it as soon as it has named a snapshot, and the sweep removes it when nothing is left to
//! drop. When the relay refused the drops turn after turn, the mark stays and says why the sweep
//! stopped trying. `sweep-candidates.json` holds the verified replacement digests captured before
//! `log.trim` removes their source entries, so a restart mid-sweep can finish dropping them; it is
//! removed when the sweep completes. `sweep-last.json` is what the relay held after the last
//! finished sweep, which `lastdb status` shows. A request of `lastdb cloud sweep` uses the request
//! files of `snapshot_state`. None of them is part of the store, so a restored device starts with
//! none.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

pub(super) use disk_format::dto_sync::SweepDueFile as Due;
use disk_format::dto_sync::SweepLastFile;
use mutation_log::EntryId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::snapshot_known as known;
use super::snapshot_state::{file_of, SWEEP};
use super::Ctx;
use crate::host::cloud_sync::SweepStatus;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::profile::private_fs as disk;

const DUE: &str = disk_format::layout::LOG_SYNC_SWEEP_DUE_FILE;
const LAST: &str = disk_format::layout::LOG_SYNC_SWEEP_LAST_FILE;
const CANDIDATES_FILE: &str = "sweep-candidates.json";
const LIMIT: usize = 64 * 1024;
/// Upper bound for `sweep-candidates.json` (262,144 hex64 digests is ~17.6 MiB in JSON).
const CANDIDATES_LIMIT: usize = 20 * 1024 * 1024;

/// Replacement evidence exists only until the sweep finishes or its snapshot is superseded.
/// Never evict an unfinished sweep to make room for another after its source rows were trimmed.
const MAX_CACHED_SWEEPS: usize = 32;
pub(super) const MAX_CACHED_DIGESTS: usize = 262_144;

#[derive(Clone, PartialEq, Eq, Hash)]
struct CandidateScope {
    home: PathBuf,
    database: String,
    relay: String,
}

#[derive(PartialEq, Eq, Hash)]
struct CandidateKey {
    scope: CandidateScope,
    snapshot: EntryId,
}

#[derive(Serialize, Deserialize)]
struct StoredCandidates {
    relay: String,
    snapshot: String,
    digests: BTreeSet<String>,
}

pub(super) type Candidates = (EntryId, BTreeSet<String>);
static CANDIDATES: LazyLock<Mutex<HashMap<CandidateKey, BTreeSet<String>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn candidate_scope(ctx: &Ctx<'_>, client: &RelayClient) -> CandidateScope {
    CandidateScope {
        home: ctx.host.home.clone(),
        database: ctx.database_id.clone(),
        // Keep the complete base, including any path that identifies a different relay.
        relay: client.base.clone(),
    }
}

fn candidates() -> std::sync::MutexGuard<'static, HashMap<CandidateKey, BTreeSet<String>>> {
    CANDIDATES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn load_candidates(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    snapshot: EntryId,
) -> Option<BTreeSet<String>> {
    let path = file_of(&ctx.host.home, &ctx.database_id, CANDIDATES_FILE);
    let bytes = match disk::read_limited(&path, CANDIDATES_LIMIT) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return None,
        Err(error) => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                "saved sweep candidate evidence could not be read; failing closed"
            );
            return None;
        }
    };
    let stored: StoredCandidates = match serde_json::from_slice(&bytes) {
        Ok(stored) => stored,
        Err(error) => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                "saved sweep candidate evidence is invalid; failing closed"
            );
            return None;
        }
    };
    if stored.relay != client.base || stored.snapshot != snapshot.to_hex() {
        return None;
    }
    if stored.digests.len() > MAX_CACHED_DIGESTS
        || stored
            .digests
            .iter()
            .any(|id| !relay_protocol::is_hex64(id))
    {
        tracing::warn!(
            target: "lastdbd::log_sync",
            "saved sweep candidate evidence failed validation; failing closed"
        );
        return None;
    }
    Some(stored.digests)
}

/// Restore evidence only for the exact signed snapshot whose source rows were read.
pub(super) fn resume_candidates(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    snapshot: EntryId,
    current: &mut Option<Candidates>,
) {
    if current.as_ref().is_some_and(|(id, _)| *id == snapshot) {
        return;
    }
    let key = CandidateKey {
        scope: candidate_scope(ctx, client),
        snapshot,
    };
    let found = candidates()
        .get(&key)
        .cloned()
        .or_else(|| load_candidates(ctx, client, snapshot));
    *current = found.map(|ids| (snapshot, ids));
}

/// Persist and cache evidence before permitting the trim that removes its source.
pub(super) fn remember_candidates(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    current: &Option<Candidates>,
) -> Result<(), String> {
    let (snapshot, ids) = current.as_ref().ok_or("missing sweep candidates")?;
    let scope = candidate_scope(ctx, client);
    let key = CandidateKey {
        scope: scope.clone(),
        snapshot: *snapshot,
    };
    if ids.iter().any(|id| !relay_protocol::is_hex64(id)) {
        return Err("sweep evidence contains an invalid digest; no log was trimmed".into());
    }
    {
        let saved = candidates();
        if saved.contains_key(&key) {
            return Ok(());
        }
        check_cache_limits(&saved, &scope, ids.len())?;
    }
    let stored = StoredCandidates {
        relay: scope.relay.clone(),
        snapshot: snapshot.to_hex(),
        digests: ids.clone(),
    };
    let bytes = serde_json::to_vec(&stored).map_err(|error| error.to_string())?;
    if bytes.len() > CANDIDATES_LIMIT {
        return Err("sweep evidence exceeds disk limit; no log was trimmed".into());
    }
    let path = file_of(&ctx.host.home, &ctx.database_id, CANDIDATES_FILE);
    disk::write_private(&path, &bytes).map_err(|error| {
        format!("sweep evidence could not be saved; no log was trimmed: {error}")
    })?;
    let mut saved = candidates();
    check_cache_limits(&saved, &scope, ids.len())?;
    saved.retain(|key, _| key.scope != scope);
    saved.insert(key, ids.clone());
    Ok(())
}

fn check_cache_limits(
    saved: &HashMap<CandidateKey, BTreeSet<String>>,
    scope: &CandidateScope,
    added: usize,
) -> Result<(), String> {
    // Capture has already carried forward any verified predecessor. Keep
    // that cache intact until the replacement fits within both limits.
    let others = saved.iter().filter(|(key, _)| key.scope != *scope);
    let count = others.clone().count();
    let total = others
        .map(|(_, set)| set)
        .fold(added, |n, set| n.saturating_add(set.len()));
    if count >= MAX_CACHED_SWEEPS || total > MAX_CACHED_DIGESTS {
        return Err("sweep evidence cache is full; no additional log was trimmed".into());
    }
    Ok(())
}

/// A finished sweep no longer needs the evidence retained across its turns or restarts.
fn forget_candidates(ctx: &Ctx<'_>, client: &RelayClient) {
    let scope = candidate_scope(ctx, client);
    candidates().retain(|key, _| key.scope != scope);
    let path = file_of(&ctx.host.home, &ctx.database_id, CANDIDATES_FILE);
    if let Err(error) = disk::remove_private(&path) {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %error,
            "the sweep candidate evidence file could not be removed"
        );
    }
}

/// Finish the sweep and release its retained evidence.
pub(super) fn finish(ctx: &Ctx<'_>, client: &RelayClient, status: &SweepStatus) {
    forget_candidates(ctx, client);
    clear_due(ctx);
    record_last(ctx, status);
}

/// True while a sweep request or an unheld due mark waits to run.
pub(super) fn pending(home: &Path, database_id: &str) -> bool {
    SWEEP.waiting(home, database_id).is_some()
        || due(home, database_id).is_some_and(|due| due.held.is_none())
}

/// Mark a trim and sweep as due for the snapshot `seq` on the relay at `relay_base`.
/// A failure to write is logged and does not fail the published snapshot: the next snapshot marks
/// again, and `lastdb cloud sweep` asks for a sweep without the mark.
pub(super) fn mark_due(ctx: &Ctx<'_>, relay_base: &str, seq: u64) {
    let due = Due {
        seq,
        relay: known::origin(relay_base),
        held: None,
    };
    if let Err(error) = write(&ctx.host.home, &ctx.database_id, DUE, &due) {
        tracing::warn!(target: "lastdbd::log_sync", %error, "the mark for a sweep could not be saved");
    }
    mark(ctx, None);
}

/// Show why a sweep of the database waits, or that none does, in the status of the node.
fn mark(ctx: &Ctx<'_>, message: Option<String>) {
    ctx.host.cloud_sync.mark_sweep(&ctx.database_id, message);
}

/// Schedule a sweep for `seq` on `relay_base` if neither `sweep-due.json` nor
/// `sweep-last.json` already covers it.
pub(super) fn ensure_due_unless_swept(ctx: &Ctx<'_>, relay_base: &str, seq: u64) {
    let origin = known::origin(relay_base);
    if due(&ctx.host.home, &ctx.database_id)
        .is_some_and(|cur| cur.relay == origin && cur.seq >= seq)
    {
        return;
    }
    let swept = read::<SweepLastFile>(&file_of(&ctx.host.home, &ctx.database_id, LAST))
        .and_then(|last| last.seq)
        .is_some_and(|swept| swept >= seq);
    if !swept {
        mark_due(ctx, relay_base, seq);
    }
}

/// The sweep stops trying for `seq` on `relay_base`: keep the mark with `reason`, and
/// show the reason in the status of the node.
pub(super) fn hold(ctx: &Ctx<'_>, relay_base: &str, seq: u64, reason: &str) {
    let message = Some(reason.to_owned());
    let due = Due {
        seq,
        relay: known::origin(relay_base),
        held: message.clone(),
    };
    if let Err(error) = write(&ctx.host.home, &ctx.database_id, DUE, &due) {
        tracing::warn!(target: "lastdbd::log_sync", %error, "the mark for a sweep could not be saved");
    }
    mark(ctx, message);
}

/// The snapshot a sweep is due for, unheld when a newer snapshot has appeared on the same relay
/// or cleared when left from another relay.
pub(super) fn refresh_due(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Option<Due> {
    let current = due(&ctx.host.home, &ctx.database_id)?;
    if current.held.is_none() {
        return Some(current);
    }
    let origin = known::origin(&client.base);
    if current.relay != origin {
        clear_due(ctx);
        return None;
    }
    let relay_seq = streams
        .iter()
        .find(|stream| stream.is(&ctx.owner_hex, &ctx.snapshot_device_hex))
        .map_or(0, |stream| stream.head_seq);
    let known_seq = known::known(&ctx.host.home, &ctx.database_id)
        .filter(|status| status.relay.as_deref() == Some(origin.as_str()))
        .and_then(|status| status.seq)
        .unwrap_or(0);
    let newest = relay_seq.max(known_seq);
    if newest > current.seq {
        mark_due(ctx, &client.base, newest);
        return Some(Due {
            seq: newest,
            relay: origin,
            held: None,
        });
    }
    Some(current)
}

/// The snapshot a sweep is due for, if one is.
fn due(home: &Path, database_id: &str) -> Option<Due> {
    read(&file_of(home, database_id, DUE))
}

/// The sweep is done, or its snapshot is no longer due on this relay.
pub(super) fn clear_due(ctx: &Ctx<'_>) {
    let _ = disk::remove_private(&file_of(&ctx.host.home, &ctx.database_id, DUE));
    mark(ctx, None);
}

/// Keep what the relay held after a finished sweep, on disk and in the status of the node.
pub(super) fn record_last(ctx: &Ctx<'_>, status: &SweepStatus) {
    let file = crate::host::cloud_sync::disk_convert::sweep_to_disk(status);
    if let Err(error) = write(&ctx.host.home, &ctx.database_id, LAST, &file) {
        tracing::warn!(target: "lastdbd::log_sync", %error, "the record of the sweep for status could not be saved");
    }
    ctx.host
        .cloud_sync
        .record_sweep(&ctx.database_id, status.clone());
}

/// Turns in a row that ended with a refused or incomplete pass, for each home and database.
static REFUSALS: LazyLock<Mutex<HashMap<(PathBuf, String), u32>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) fn clear_refusals(home: &Path, database_id: &str) {
    refusals().remove(&(home.to_path_buf(), database_id.to_owned()));
}

pub(super) fn next_refusal(home: &Path, database_id: &str) -> u32 {
    let mut map = refusals();
    let turns = map
        .entry((home.to_path_buf(), database_id.to_owned()))
        .or_insert(0);
    *turns += 1;
    *turns
}

fn refusals() -> std::sync::MutexGuard<'static, HashMap<(PathBuf, String), u32>> {
    REFUSALS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The last finished sweep of the database `database_id` recorded in `home`, and why a sweep
/// that is due waits, if either is recorded.
pub(crate) fn last(home: &Path, database_id: &str) -> Option<SweepStatus> {
    let held = due(home, database_id).and_then(|due| due.held);
    let last: Option<SweepStatus> = read::<SweepLastFile>(&file_of(home, database_id, LAST))
        .map(crate::host::cloud_sync::disk_convert::sweep_from_disk);
    if last.is_none() && held.is_none() {
        return None;
    }
    Some(SweepStatus {
        message: held,
        ..last.unwrap_or_default()
    })
}

fn write<T: Serialize>(
    home: &Path,
    database_id: &str,
    name: &str,
    value: &T,
) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|error| error.to_string())?;
    disk::write_private(&file_of(home, database_id, name), &bytes)
        .map_err(|error| error.to_string())
}

fn read<T: DeserializeOwned>(path: &Path) -> Option<T> {
    let bytes = disk::read_limited(path, LIMIT).ok().flatten()?;
    serde_json::from_slice(&bytes).ok()
}
