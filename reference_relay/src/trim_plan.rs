//! Per-stream verification, planning, and deletion helpers for `log/trim`, for a personal and a
//! shared database alike.
//!
//! What may go, where a trim ends and that the birth stays are the rules of
//! `relay_protocol` (`trim_permits`, `trim_stop`, `trim_keeps_birth`), which the LastDB Cloud relay
//! calls too. This file reads the stream directory for them and deletes what they allow.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use mutation_log::SignedEntry;
use relay_protocol::{
    error_fields, trim_keeps_birth, trim_permits, trim_refused, trim_stop, Holder, TrimItem,
};
use tokio::fs;

use crate::error::{ApiError, ApiResult};
use crate::heads::{FloorFile, FLOOR_FILE};
use crate::segment::{self, StoredLogItem};
use crate::store::{atomic_write, read_log_item, Store};

pub(crate) struct TrimScope<'a> {
    pub(crate) store: &'a Store,
    pub(crate) database_id: &'a str,
    pub(crate) writer: &'a str,
}

impl TrimScope<'_> {
    pub(crate) fn stream_dir(&self, device: &str) -> PathBuf {
        let mut p = self.store.root.join("logs");
        p.extend([self.database_id, self.writer, device]);
        p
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
    dir: PathBuf,
    floor: Option<(u64, String)>,
    covered: Vec<u64>,
}

fn is_grant(item: &StoredLogItem) -> bool {
    matches!(
        item,
        StoredLogItem::Entry(entry) if matches!(entry.as_ref(), SignedEntry::Grant { .. })
    )
}

fn permits(is_snapshot: bool, item: &StoredLogItem) -> ApiResult<bool> {
    match item {
        StoredLogItem::Segment { .. } => Ok(trim_permits(is_snapshot, TrimItem::Segment)),
        StoredLogItem::Entry(entry) => {
            let value = serde_json::to_value(entry)
                .map_err(|_| ApiError::invalid(error_fields::ENTRIES))?;
            Ok(trim_permits(is_snapshot, TrimItem::of(&value)))
        }
    }
}

fn keeps_birth(first: Option<&StoredLogItem>, stop: u64) -> ApiResult<bool> {
    match first {
        None => Ok(trim_keeps_birth(None, stop)?),
        Some(StoredLogItem::Segment { .. }) => Ok(trim_keeps_birth(Some(TrimItem::Segment), stop)?),
        Some(StoredLogItem::Entry(entry)) => {
            let value = serde_json::to_value(entry)
                .map_err(|_| ApiError::invalid(error_fields::ENTRIES))?;
            Ok(trim_keeps_birth(Some(TrimItem::of(&value)), stop)?)
        }
    }
}

pub(crate) async fn plan(
    scope: &TrimScope<'_>,
    device: &str,
    through: u64,
    expect: Option<&str>,
    is_snapshot: bool,
) -> ApiResult<Plan> {
    let dir = scope.stream_dir(device);
    let current_floor = scope.floor(device);
    if through < current_floor {
        return Err(ApiError::invalid(error_fields::THROUGH));
    }
    if through == 0 {
        return Ok(Plan {
            writer: scope.writer.to_owned(),
            device: device.to_owned(),
            dir,
            floor: None,
            covered: Vec::new(),
        });
    }
    let head = scope
        .store
        .heads
        .head_seq(scope.database_id, scope.writer, device);
    if head.is_none_or(|h| h < through) {
        return Err(ApiError::invalid(error_fields::THROUGH));
    }
    let floor = if through > current_floor {
        match fs::read(dir.join(format!("{through}.json"))).await {
            Ok(bytes) => {
                let last: StoredLogItem = serde_json::from_slice(&bytes)
                    .map_err(|_| ApiError::invalid(error_fields::THROUGH))?;
                let hash = segment::last_hash(&last)?;
                let (first_seq, last_seq) = segment::covers(through, &last);
                let holder = Holder {
                    first_seq,
                    last_seq,
                    last_hash: Some(&hash),
                };
                trim_stop(through, expect, Some(holder))?;
                Some((through, hash))
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                inside_segment(&dir, current_floor, through).await?
            }
            Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
        }
    } else if let Some(want) = expect {
        let raw = fs::read(dir.join(FLOOR_FILE))
            .await
            .map_err(|_| ApiError::invalid(error_fields::THROUGH))?;
        let rec: FloorFile =
            serde_json::from_slice(&raw).map_err(|_| ApiError::invalid(error_fields::THROUGH))?;
        if rec.seq != through || rec.hash != want {
            return Err(ApiError::invalid(error_fields::THROUGH));
        }
        None
    } else {
        None
    };
    let dropped_through = floor.as_ref().map_or(current_floor, |(seq, _)| *seq);
    let covered = stored_seqs(&dir, 1, dropped_through).await?;
    // The birth stays. A stream that holds only the birth is left as it is (no floor, so a
    // read from 1 still finds it); a stream where the birth would go with later entries is
    // refused, because the floor would hide it.
    let first = if covered.first() == Some(&1) {
        Some(read_log_item(&dir.join("1.json")).await?)
    } else {
        None
    };
    if keeps_birth(first.as_ref(), dropped_through)? {
        return Ok(Plan {
            writer: scope.writer.to_owned(),
            device: device.to_owned(),
            dir,
            floor: None,
            covered: Vec::new(),
        });
    }
    for seq in &covered {
        let item = read_log_item(&dir.join(format!("{seq}.json"))).await?;
        if !permits(is_snapshot, &item)? {
            return Err(trim_refused().into());
        }
    }
    Ok(Plan {
        writer: scope.writer.to_owned(),
        device: device.to_owned(),
        dir,
        floor,
        covered,
    })
}

/// The floor of a trim to `through` when no item ends at `through`: it falls inside a stored
/// segment, which stays whole. The floor is the last item before that segment, `None` when there
/// is none above the current floor. No stored item holding `through` is 400 `through`.
async fn inside_segment(
    dir: &Path,
    current_floor: u64,
    through: u64,
) -> ApiResult<Option<(u64, String)>> {
    let above = stored_seqs(dir, through + 1, u64::MAX).await?;
    let holder = match above.first() {
        Some(key) => {
            let item = read_log_item(&dir.join(format!("{key}.json"))).await?;
            let (first_seq, last_seq) = segment::covers(*key, &item);
            Some(Holder {
                first_seq,
                last_seq,
                last_hash: None,
            })
        }
        None => None,
    };
    trim_stop(through, None, holder)?;
    let below = stored_seqs(dir, current_floor + 1, through).await?;
    let Some(last) = below.last() else {
        return Ok(None);
    };
    let item = read_log_item(&dir.join(format!("{last}.json"))).await?;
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
    if let Some((seq, hash)) = &plan.floor {
        let rec = FloorFile {
            seq: *seq,
            hash: hash.clone(),
        };
        let bytes =
            serde_json::to_vec(&rec).map_err(|_| ApiError::unavailable(error_fields::FLOOR))?;
        atomic_write(&plan.dir.join(FLOOR_FILE), &bytes).await?;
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
        stored_seqs(&plan.dir, 1, *through).await?
    } else {
        plan.covered.clone()
    };
    for seq in &covered {
        let file = plan.dir.join(format!("{seq}.json"));
        let (entries, length) = match fs::read(&file).await {
            Ok(bytes) => {
                let item = serde_json::from_slice::<StoredLogItem>(&bytes).ok();
                // A grant goes from the log, not from admission: keep it before the delete.
                if let Some(StoredLogItem::Entry(grant)) =
                    item.as_ref().filter(|item| is_grant(item))
                {
                    keep_grant(scope, grant.as_ref()).await?;
                }
                released(item.as_ref(), bytes.len())
            }
            Err(_) => (1, 0),
        };
        match fs::remove_file(&file).await {
            Ok(()) => {
                done.0 += entries;
                done.1 += length;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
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

/// The entries and the bytes a trim releases for one stored item of `stored` bytes. An entry
/// weighs as the signed entry an append counted: the row it is stored under adds nothing. The
/// entries of a segment weigh as its blob.
fn released(item: Option<&StoredLogItem>, stored: usize) -> (u64, u64) {
    match item {
        Some(StoredLogItem::Segment { segment }) => (segment.last_seq - segment.first_seq + 1, 0),
        Some(StoredLogItem::Entry(entry)) => {
            let entry = serde_json::to_vec(entry).map_or(stored, |entry| entry.len());
            (1, entry as u64)
        }
        None => (1, stored as u64),
    }
}

async fn keep_grant(scope: &TrimScope<'_>, grant: &SignedEntry) -> ApiResult<()> {
    let dir = kept_grants_dir(&scope.store.root, scope.database_id);
    fs::create_dir_all(&dir)
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    let hash = crate::heads::hash_of(grant)?;
    let bytes =
        segment::entry_row(grant).ok_or_else(|| ApiError::unavailable(error_fields::STORAGE))?;
    atomic_write(&dir.join(format!("{hash}.json")), &bytes).await
}

async fn stored_seqs(dir: &Path, min: u64, max: u64) -> ApiResult<Vec<u64>> {
    let mut found = Vec::new();
    let mut files = fs::read_dir(dir)
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    while let Some(file) = files
        .next_entry()
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?
    {
        let seq = file
            .file_name()
            .to_str()
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| name.parse::<u64>().ok());
        if let Some(seq) = seq.filter(|s| *s >= min && *s <= max) {
            found.push(seq);
        }
    }
    found.sort_unstable();
    Ok(found)
}
