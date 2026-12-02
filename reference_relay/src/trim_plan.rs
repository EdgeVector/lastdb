//! Per-stream verification, planning, and deletion helpers for `log/trim`, for a personal and a
//! shared database alike.
//!
//! What may go, where a trim ends and that the birth stays are the rules of
//! `relay_protocol` (`trim_permits`, `trim_stop`, `trim_keeps_birth`), which the Exemem relay
//! calls too. This file reads the stream directory for them and deletes what they allow.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use relay_protocol::{trim_keeps_birth, trim_permits, trim_refused, trim_stop, Holder, TrimItem};
use serde_json::Value;
use tokio::fs;

use crate::error::{ApiError, ApiResult};
use crate::heads::{FloorFile, FLOOR_FILE};
use crate::segment;
use crate::store::{atomic_write, LogStream, Store};

pub(crate) struct TrimScope<'a> {
    pub(crate) store: &'a Store,
    pub(crate) database_id: &'a str,
    pub(crate) writer: &'a str,
}

impl TrimScope<'_> {
    pub(crate) fn stream<'a>(&'a self, device: &'a str) -> LogStream<'a> {
        LogStream {
            database: self.database_id,
            writer: self.writer,
            device,
        }
    }

    pub(crate) fn floor(&self, device: &str) -> u64 {
        self.store
            .heads
            .floor(self.database_id, self.writer, device)
    }
}

pub(crate) struct Plan {
    writer: String,
    device: String,
    floor: Option<(u64, String)>,
    covered: Vec<u64>,
}

fn is_grant(entry: &Value) -> bool {
    entry.get("kind").and_then(Value::as_str) == Some("grant")
}

pub(crate) async fn plan(
    scope: &TrimScope<'_>,
    device: &str,
    through: u64,
    expect: Option<&str>,
    is_snapshot: bool,
) -> ApiResult<Plan> {
    let stream = scope.stream(device);
    let current_floor = scope.floor(device);
    if through < current_floor {
        return Err(ApiError::invalid("through"));
    }
    if through == 0 {
        return Ok(Plan {
            writer: scope.writer.to_owned(),
            device: device.to_owned(),
            floor: None,
            covered: Vec::new(),
        });
    }
    let head = scope
        .store
        .heads
        .head_seq(scope.database_id, scope.writer, device);
    if head.is_none_or(|h| h < through) {
        return Err(ApiError::invalid("through"));
    }
    let floor = if through > current_floor {
        match scope.store.read_item(stream, through).await? {
            Some(bytes) => {
                let last: Value =
                    serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid("through"))?;
                let hash = segment::last_hash(&last)?;
                let (first_seq, last_seq) = segment::covers(through, &last)?;
                let holder = Holder {
                    first_seq,
                    last_seq,
                    last_hash: Some(&hash),
                };
                trim_stop(through, expect, Some(holder))?;
                Some((through, hash))
            }
            None => inside_segment(scope.store, stream, current_floor, through).await?,
        }
    } else if let Some(want) = expect {
        let (_, hash) = scope
            .store
            .heads
            .floor_info(stream.database, stream.writer, stream.device);
        if hash.as_deref() != Some(want) {
            return Err(ApiError::invalid("through"));
        }
        None
    } else {
        None
    };
    let dropped_through = floor.as_ref().map_or(current_floor, |(seq, _)| *seq);
    let covered = scope.store.item_seqs(stream, 1, dropped_through).await?;
    // The birth stays. A stream that holds only the birth is left as it is (no floor, so a
    // read from 1 still finds it); a stream where the birth would go with later entries is
    // refused, because the floor would hide it.
    let first = if covered.first() == Some(&1) {
        Some(scope.store.item(stream, 1).await?)
    } else {
        None
    };
    if trim_keeps_birth(first.as_ref().map(TrimItem::of), dropped_through)? {
        return Ok(Plan {
            writer: scope.writer.to_owned(),
            device: device.to_owned(),
            floor: None,
            covered: Vec::new(),
        });
    }
    for seq in &covered {
        let item = scope.store.item(stream, *seq).await?;
        if !trim_permits(is_snapshot, TrimItem::of(&item)) {
            return Err(trim_refused().into());
        }
    }
    Ok(Plan {
        writer: scope.writer.to_owned(),
        device: device.to_owned(),
        floor,
        covered,
    })
}

/// The floor of a trim to `through` when no item ends at `through`: it falls inside a stored
/// segment, which stays whole. The floor is the last item before that segment, `None` when there
/// is none above the current floor. No stored item holding `through` is 400 `through`.
async fn inside_segment(
    store: &Store,
    stream: LogStream<'_>,
    current_floor: u64,
    through: u64,
) -> ApiResult<Option<(u64, String)>> {
    let above = store.item_seqs(stream, through + 1, u64::MAX).await?;
    let holder = match above.first() {
        Some(key) => {
            let item = store.item(stream, *key).await?;
            let (first_seq, last_seq) = segment::covers(*key, &item)?;
            Some(Holder {
                first_seq,
                last_seq,
                last_hash: None,
            })
        }
        None => None,
    };
    trim_stop(through, None, holder)?;
    let below = store.item_seqs(stream, current_floor + 1, through).await?;
    let Some(last) = below.last() else {
        return Ok(None);
    };
    let item = store.item(stream, *last).await?;
    Ok(Some((*last, segment::last_hash(&item)?)))
}

/// Drop what a plan names. `done` counts the entries that went and the length of their files,
/// one at a time, so a failure in the middle still leaves the count of what it dropped. A
/// segment counts the entries it held and no length: its bytes are its blob's.
pub(crate) async fn apply(
    scope: &TrimScope<'_>,
    plan: &Plan,
    done: &mut (u64, u64),
) -> ApiResult<()> {
    let stream = LogStream {
        database: scope.database_id,
        writer: &plan.writer,
        device: &plan.device,
    };
    if let Some(log) = &scope.store.lastdb {
        return apply_lastdb(&scope.store.heads, log, stream, &plan.covered, done).await;
    }
    let dir = scope.store.stream_dir(stream);
    if let Some((seq, hash)) = &plan.floor {
        let rec = FloorFile {
            seq: *seq,
            hash: hash.clone(),
        };
        let bytes = serde_json::to_vec(&rec).map_err(|_| ApiError::invalid("floor"))?;
        atomic_write(&dir.join(FLOOR_FILE), &bytes).await?;
        let heads = &scope.store.heads;
        heads.set_floor(
            scope.database_id,
            &plan.writer,
            &plan.device,
            *seq,
            hash.clone(),
        );
    }
    let covered = if let Some((through, _)) = &plan.floor {
        scope.store.item_seqs(stream, 1, *through).await?
    } else {
        plan.covered.clone()
    };
    for seq in &covered {
        let file = dir.join(format!("{seq}.json"));
        let (entries, length) = match fs::read(&file).await {
            Ok(bytes) => {
                let item = serde_json::from_slice::<Value>(&bytes).ok();
                // A grant goes from the log, not from admission: keep it before the delete.
                if let Some(grant) = item.as_ref().filter(|item| is_grant(item)) {
                    keep_grant(scope, grant).await?;
                }
                match item.and_then(|item| segment::span(&item).ok().flatten()) {
                    Some(span) => (span.last_seq - span.first_seq + 1, 0),
                    None => (1, bytes.len() as u64),
                }
            }
            Err(_) => (1, 0),
        };
        match fs::remove_file(&file).await {
            Ok(()) => {
                done.0 += entries;
                done.1 += length;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err(ApiError::invalid("data_dir")),
        }
    }
    Ok(())
}

/// Where the relay keeps the grant entries of a database that a trim dropped from its log:
/// `<data-dir>/grants/<database>/<entry hash>.json`. The grant index is rebuilt from these and
/// from the grants still in the log (`grant_load.rs`), so admission does not depend on the log.
pub(crate) fn kept_grants_dir(root: &Path, database_id: &str) -> PathBuf {
    root.join("grants").join(database_id)
}

async fn keep_grant(scope: &TrimScope<'_>, grant: &Value) -> ApiResult<()> {
    let dir = kept_grants_dir(&scope.store.root, scope.database_id);
    fs::create_dir_all(&dir)
        .await
        .map_err(|_| ApiError::invalid("data_dir"))?;
    let hash = crate::heads::hash_of(grant)?;
    let bytes = serde_json::to_vec(grant).map_err(|_| ApiError::invalid("entries"))?;
    atomic_write(&dir.join(format!("{hash}.json")), &bytes).await
}

async fn apply_lastdb(
    heads: &crate::heads::Heads,
    log: &crate::lastdb_log::LastdbLog,
    stream: LogStream<'_>,
    covered: &[u64],
    done: &mut (u64, u64),
) -> ApiResult<()> {
    // A grant may take two mutations (retain and delete); the floor takes one.
    for batch in covered.chunks((lastdb_app_client::MUTATIONS_PER_BATCH - 1) / 2) {
        let (mut entries, mut released) = (0, 0);
        let mut floor = None;
        let mut grants = Vec::new();
        let mut spilled = Vec::new();
        for seq in batch {
            let bytes = log
                .item(stream, *seq)
                .await?
                .ok_or_else(|| ApiError::not_found("entries"))?;
            let item: Value =
                serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid("entries"))?;
            let hash = segment::last_hash(&item)?;
            match segment::span(&item)? {
                Some(span) => entries += span.last_seq - span.first_seq + 1,
                None => {
                    entries += 1;
                    released += bytes.len() as u64;
                }
            }
            if let Some(digest) = crate::lastdb_log::spilled_digest(&bytes) {
                spilled.push(digest);
            }
            if is_grant(&item) {
                grants.push((hash.clone(), bytes));
            }
            floor = Some(FloorFile { seq: *seq, hash });
        }
        if let Some(floor) = floor {
            log.trim(stream, &floor, batch, &grants).await?;
            heads.set_floor(
                stream.database,
                stream.writer,
                stream.device,
                floor.seq,
                floor.hash,
            );
            done.0 += entries;
            done.1 += released;
            for digest in spilled {
                log.remove_spill(&digest).await;
            }
        }
    }
    Ok(())
}
