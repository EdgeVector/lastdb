//! A database that is behind what the relay kept catches up when the node starts.
//!
//! The owner's devices publish one snapshot of a database (`snapshot`), and the relay then
//! drops every entry it covers. A device that reads a stream from below what the relay kept
//! (`log.read` answers 410) cannot read on. It takes the newest snapshot in place of its store
//! and keeps its own stream: it is the same home and the same device, it signs on from its own
//! position, and the entries it has not sent are still queued, with the bytes and the numbers
//! they were signed with. It is the same for a device that fell behind, a new owner device and
//! a new member. The design is `docs/designs/catch-up-at-startup.md`.
//!
//! The store is replaced only while the node does not serve: [`start`] runs for each database
//! before the sockets open. A turn of a running node that finds the database behind leaves a
//! mark ([`note_behind`]) and changes nothing else.
//!
//! The steps of [`start`], for a database with a mark or one that the relay says is behind:
//!
//! 1. Install the snapshot's files beside the store (`<store>.restore`), checked against the
//!    signed `snapshot` entry and its manifest. A failure here records its cause in the mark,
//!    and the node serves the store it has.
//! 2. Keep this device's own stream beside the mark: the newest entry it signed, the position
//!    the relay confirmed, each unsent entry with its sealed file, and a member's rows of its
//!    own proposals. Then the mark says `replacing`.
//! 3. Close the store, move its files aside, move the installed files in, and open the store.
//! 4. Adopt: the store takes an author stream of its own, must hold exactly the snapshot's
//!    positions, and holds the kept stream again (`adopt_restored_snapshot`). Then the mark
//!    says `applying`.
//! 5. Read this device's own entries after the snapshot's position from the relay, as the
//!    entries of any stream, and apply the unsent entries from the spool the same way. Then the
//!    mark goes. The normal sender sends the spool in the next turn.
//!
//! A stop at any point leaves the mark, and the next start goes on: from `behind` it starts
//! again, from `replacing` it installs the snapshot again and adopts with the kept stream, and
//! from `applying` it reads on. An unsent entry is in the old store or beside the mark until
//! the restored store holds it.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::storage::disk_backup::accepted::{Entry, EntryFile, LocalEntry, OwnStream};
use mutation_log::entry_hash;
use serde::{Deserialize, Serialize};

use super::snapshot_entry::SnapshotStream;
use super::snapshot_manifest as manifest;
use super::snapshot_restore::{adopt, install_database_snapshot, SnapshotBase};
use super::snapshot_state::file_of;
use super::{cited, incoming, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};
use crate::profile::private_fs as disk;
use crate::registered_share::{self, RegisteredShare};

/// The mark of a database that is behind, beside its sync state.
const MARK: &str = "restore-pending";
/// The folder of the unsent entries of this device's own stream, kept while the store is replaced.
const KEPT: &str = "restore-own";
/// The mark holds a member's rows of its own proposals, so it is not small.
const MARK_LIMIT: usize = 64 << 20;
/// A signed entry of the spool, read back from the kept folder.
const ENTRY_LIMIT: usize = 8 << 20;
/// A sealed file of the spool, read back from the kept folder.
const FILE_LIMIT: usize = 64 << 20;
/// How long a start waits for the relay to say whether a database is behind.
const ASK: Duration = Duration::from_secs(5);
/// The spool is read this many entries at a time.
const PAGE: u32 = 90;
/// Signed-log rows staged in one commit.
const ROWS: usize = 500;

/// Where the store of a shared database lives on this node.
#[derive(Clone, Copy)]
pub(super) enum Place<'a> {
    /// A shared database this node owns.
    Owned,
    /// A shared database this node received: its replica.
    Member(&'a RegisteredShare),
}

/// Where the catch-up of a database stands.
#[derive(Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
enum Mark {
    /// The database is behind. The next start restores it. `cause` is why the last start
    /// did not, at `at_ms`.
    Behind {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<String>,
        at_ms: u64,
    },
    /// The own stream is kept and the store is being replaced by the snapshot.
    Replacing {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        own: Option<Own>,
    },
    /// The restored store holds the own stream again. Its entries through `through` are still
    /// to be applied.
    Applying { through: u64 },
}

/// This device's own stream of a database, as its store held it before the snapshot replaced it.
#[derive(Clone, Serialize, Deserialize)]
struct Own {
    /// The newest entry this device signed.
    head: LocalEntry,
    /// The spool position the relay confirmed.
    sent: u64,
    /// The entries after `sent`. Their bytes are in the kept folder.
    unsent: Vec<Unsent>,
    /// A member's rows of its own proposals, by idempotency key.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    mine: Vec<(String, Vec<u8>)>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Unsent {
    sequence: u64,
    /// SHA-256 and length of the sealed file the entry names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    file: Option<(String, u64)>,
}

impl Own {
    /// The stream as the store takes it: the kept entries with their bytes.
    fn stream(&self, dir: &Path) -> Result<OwnStream, String> {
        let mut unsent = Vec::with_capacity(self.unsent.len());
        for entry in &self.unsent {
            let signed = disk::read_limited(&entry_path(dir, entry.sequence), ENTRY_LIMIT)
                .ok()
                .flatten()
                .ok_or("a kept entry of this device's own stream is missing")?;
            unsent.push(Entry {
                sequence: entry.sequence,
                signed,
                file: entry.file.as_ref().map(|(sha256, bytes)| EntryFile {
                    path: file_path(dir, entry.sequence),
                    sha256: sha256.clone(),
                    bytes: *bytes,
                }),
            });
        }
        Ok(OwnStream {
            head: self.head.clone(),
            sent: self.sent,
            unsent,
        })
    }
}

fn entry_path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!("{sequence:020}.entry"))
}

fn file_path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!("{sequence:020}.bin"))
}

fn now_ms() -> u64 {
    crate::log_sync::chain_grant::now_ms()
}

/// True when `error`, of a turn of a database, is a read behind what the relay kept.
pub(super) fn behind(error: &str) -> bool {
    error.contains(BEHIND_THE_TRIM)
}

fn read_mark(home: &Path, database_id: &str) -> Result<Option<Mark>, String> {
    let bytes = disk::read_limited(&file_of(home, database_id, MARK), MARK_LIMIT)
        .map_err(|error| format!("the catch-up mark of this database cannot be read: {error}"))?;
    bytes
        .map(|bytes| {
            serde_json::from_slice(&bytes)
                .map_err(|_| "the catch-up mark of this database is not valid".to_owned())
        })
        .transpose()
}

fn write_mark(home: &Path, database_id: &str, mark: &Mark) -> Result<(), String> {
    let bytes = serde_json::to_vec(mark).map_err(|_| "cannot encode the catch-up mark")?;
    disk::write_private(&file_of(home, database_id, MARK), &bytes)
        .map_err(|error| format!("the catch-up mark of this database cannot be written: {error}"))
}

/// The catch-up ended: the mark goes, then what was kept for it.
fn clear(home: &Path, database_id: &str) -> Result<(), String> {
    disk::remove_private(&file_of(home, database_id, MARK)).map_err(|error| {
        format!("the catch-up mark of this database cannot be removed: {error}")
    })?;
    let _ = manifest::remove_tree(&file_of(home, database_id, KEPT));
    Ok(())
}

/// A turn of a running node read behind what the relay kept: leave the mark for the next start.
/// A mark that is there stays as it is.
pub(super) fn note_behind(home: &Path, database_id: &str) {
    if matches!(read_mark(home, database_id), Ok(None)) {
        let mark = Mark::Behind {
            cause: None,
            at_ms: now_ms(),
        };
        if let Err(error) = write_mark(home, database_id, &mark) {
            tracing::warn!(target: "lastdbd::log_sync", %database_id, %error, "a database is behind and its mark was not written");
        }
    }
}

/// What a turn of a running node does about the mark of its database. `Ok(true)`: there is
/// none, and the turn runs. `Ok(false)`: the restored store read on and applied its own
/// entries, which was this turn. `Err`: the database waits for the next start.
pub(super) async fn in_turn(ctx: &Ctx<'_>, client: &RelayClient) -> Result<bool, String> {
    let (home, id) = (&ctx.host.home, ctx.database_id.as_str());
    match read_mark(home, id)? {
        None => Ok(true),
        Some(Mark::Applying { through }) => match apply_own(ctx, client, through).await {
            Ok(()) => clear(home, id).map(|()| false),
            Err(error) if behind(&error) => {
                // A newer snapshot passed this store too. Its own stream is whole in it, so
                // the next start keeps it again.
                let mark = Mark::Behind {
                    cause: None,
                    at_ms: now_ms(),
                };
                write_mark(home, id, &mark)?;
                Err(error)
            }
            Err(error) => Err(error),
        },
        Some(_) => Err(format!(
            "{BEHIND_THE_TRIM}: this database catches up when the node starts"
        )),
    }
}

/// The startup step of one database: catch it up when it has a mark, or when the relay says it
/// is behind. `ask` is false once the relay did not answer in time, and then only a mark
/// starts a catch-up. The caller holds the turn lock of the database, and the node does not
/// serve yet. On `Err` the node serves the store it has.
pub(super) async fn start(
    host: &Arc<Host>,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
    place: Place<'_>,
    ask: &mut bool,
) -> Result<(), String> {
    let home = &host.home;
    let id = target.database_id.clone();
    let ctx = Ctx { host, target };
    let kept = match read_mark(home, &id)? {
        Some(Mark::Applying { through }) => match apply_own(&ctx, client, through).await {
            Err(error) if behind(&error) => None,
            done => return done.and_then(|()| clear(home, &id)),
        },
        Some(Mark::Replacing { own }) => Some(own),
        Some(Mark::Behind { .. }) => None,
        None => {
            if !*ask {
                return Ok(());
            }
            match tokio::time::timeout(ASK, incoming::reads_behind(&ctx, client)).await {
                Ok(Ok(true)) => None,
                Ok(_) => return Ok(()),
                Err(_) => {
                    *ask = false;
                    return Ok(());
                }
            }
        }
    };
    let replacing = kept.is_some();
    let (base, own) = match prepare(&ctx, client, place, kept).await {
        Ok(prepared) => prepared,
        Err(cause) => {
            if !replacing {
                // The store is the one the node had. It serves it, and the mark says why.
                let mark = Mark::Behind {
                    cause: Some(cause.clone()),
                    at_ms: now_ms(),
                };
                write_mark(home, &id, &mark)?;
            }
            return Err(cause);
        }
    };
    replace(host, client, ctx, place, &base, own).await
}

/// Steps 1 and 2: install the newest snapshot beside the store, and keep the own stream.
/// `kept` is the stream an earlier start kept.
async fn prepare(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    place: Place<'_>,
    kept: Option<Option<Own>>,
) -> Result<(SnapshotBase, Option<Own>), String> {
    let (home, id) = (&ctx.host.home, ctx.database_id.as_str());
    let staged = staging(ctx.host, id, place)?;
    manifest::remove_tree(&staged)
        .map_err(|error| format!("remove an earlier restore of this database: {error}"))?;
    let mut streams = client.streams(id, &ctx.publisher_hex).await?;
    let Some(base) =
        install_database_snapshot(&staged, &SnapshotStream::from_ctx(ctx), client, &streams)
            .await?
    else {
        return Err(format!(
            "{BEHIND_THE_TRIM}: the relay holds no snapshot of this database"
        ));
    };
    let own = match kept {
        Some(own) => own,
        None => {
            if ctx.node_hex != ctx.publisher_hex {
                streams.extend(client.streams(id, &ctx.node_hex).await?);
            }
            let relay = streams
                .iter()
                .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex));
            let own = keep(ctx, relay).await?;
            write_mark(home, id, &Mark::Replacing { own: own.clone() })?;
            own
        }
    };
    if let Some(own) = &own {
        let covered = base.through_of(&ctx.own_stream).unwrap_or(0);
        if covered > own.head.seq {
            return Err(format!(
                "this device cannot continue its stream on this database: the snapshot holds \
                 its entries through {covered}, and the device signed them through {}",
                own.head.seq
            ));
        }
    }
    Ok((base, own))
}

/// Step 2: copy this device's own stream out of the store that the snapshot replaces. `None`
/// when the device signed no entry of the database. `relay` is the relay's head of the stream.
/// A device whose stream the relay does not hold as the device left it is refused.
async fn keep(ctx: &Ctx<'_>, relay: Option<&RelayStream>) -> Result<Option<Own>, String> {
    const CANNOT: &str = "this device cannot continue its stream on this database";
    let head = ctx
        .store
        .mutation_manager()
        .local_stream_head()
        .await
        .map_err(|error| format!("{CANNOT}: {error}"))?;
    let Some(head) = head else {
        return Ok(None);
    };
    let status = ctx.runtime.accepted_status();
    if status.gap || status.head != head.seq {
        return Err(format!(
            "{CANNOT}: its spool ends at entry {} and the newest entry it signed is {}",
            status.head, head.seq
        ));
    }
    let relay_seq = relay.map_or(0, |stream| stream.head_seq);
    if relay_seq < status.acked || relay_seq > head.seq {
        return Err(format!(
            "{CANNOT}: the relay holds its entries through {relay_seq}, and the device sent \
             them through {} and signed them through {}",
            status.acked, head.seq
        ));
    }
    if let (Some(row), Some(relay)) = (ctx.own_head().await?, relay) {
        if row.seq == relay.head_seq && row.hash != relay.head_hash {
            return Err(format!(
                "{CANNOT}: the relay's head of this device's stream, entry {}, is not the entry \
                 in the device's own head row",
                row.seq
            ));
        }
    }
    let dir = file_of(&ctx.host.home, &ctx.database_id, KEPT);
    manifest::remove_tree(&dir)
        .and_then(|()| std::fs::create_dir_all(dir.parent().unwrap_or(&dir)))
        .and_then(|()| manifest::reserve_destination(&dir))
        .map_err(|error| format!("the own stream of this database cannot be kept: {error}"))?;
    let failed = |error: std::io::Error| format!("an unsent entry cannot be kept: {error}");
    let mut unsent = Vec::new();
    let mut after = status.acked;
    while after < head.seq {
        let runtime = Arc::clone(&ctx.runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool of this device could not be read: {error:?}"))?;
        if page.items.is_empty() {
            return Err(format!(
                "{CANNOT}: its spool holds no entry after {after}, and the stream ends at {}",
                head.seq
            ));
        }
        for item in page.items {
            disk::write_private(&entry_path(&dir, item.sequence), &item.signed).map_err(failed)?;
            if let Some(file) = &item.file {
                let sealed = std::fs::read(&file.path).map_err(failed)?;
                disk::write_private(&file_path(&dir, item.sequence), &sealed).map_err(failed)?;
            }
            unsent.push(Unsent {
                sequence: item.sequence,
                file: item.file.map(|file| (file.sha256, file.bytes)),
            });
            after = item.sequence;
        }
    }
    Ok(Some(Own {
        head,
        sent: status.acked,
        unsent,
        mine: cited::mine_rows(&ctx.store).await?,
    }))
}

/// Steps 3 to 5: put the installed snapshot in the place of the store, adopt it with the kept
/// stream, and apply the own entries it does not hold yet.
async fn replace(
    host: &Arc<Host>,
    client: &RelayClient,
    ctx: Ctx<'_>,
    place: Place<'_>,
    base: &SnapshotBase,
    own: Option<Own>,
) -> Result<(), String> {
    let home = &host.home;
    let id = ctx.database_id.clone();
    let staged = staging(host, &id, place)?;
    let birth = ctx.birth_entry.clone();
    // The old store closes now: nothing reads it again.
    drop(ctx);
    let store = match place {
        Place::Owned => {
            host.owned
                .install_store(home, &host.keypair, &id, &staged)
                .await?
        }
        Place::Member(share) => registered_share::install_replica(host, &share.id, &staged)
            .await
            .map_err(|error| format!("the restored replica could not be opened: {error}"))?,
    };
    let held = cited::birth(&store).await?;
    let same = match &held {
        Some(entry) => entry_hash(entry).ok() == entry_hash(&birth).ok(),
        None => false,
    };
    if !same {
        return Err("the snapshot of this database holds another birth".into());
    }
    // Opening the store made a new author for it. A device that joined the database by id has no
    // birth of its own to give that author, so it signs only once the birth is bound again, as
    // `owned_turn` binds it; without this its writes wait for the next turn (`birth_pending`).
    if let Place::Owned = place {
        let author = crate::database_author::owned(home, &id)
            .ok_or("the restored store does not sign its writes on this node")?;
        let hash = entry_hash(&birth).map_err(|error| error.to_string())?;
        author.bind_birth(hash, birth.header().lamport);
    }
    let target = match place {
        Place::Owned => SyncDatabase::owned(host, &id, store, birth)?,
        Place::Member(share) => SyncDatabase::member(host, share, store, birth)?,
    };
    let ctx = Ctx {
        host,
        target: Arc::new(target),
    };
    let stream = own
        .as_ref()
        .map(|own| own.stream(&file_of(home, &id, KEPT)))
        .transpose()?;
    adopt(&ctx, base, stream).await?;
    tracing::info!(
        target: "lastdbd::log_sync",
        database = %id,
        snapshot_seq = base.snapshot_seq,
        files = base.files,
        own_head = own.as_ref().map_or(0, |own| own.head.seq),
        unsent = own.as_ref().map_or(0, |own| own.unsent.len()),
        "a database behind the relay took the newest snapshot and kept its own stream"
    );
    let Some(own) = own else {
        return clear(home, &id);
    };
    let through = own.head.seq;
    let rows: Vec<LogRow> = own
        .mine
        .into_iter()
        .map(|(key, value)| LogRow {
            key,
            value: Some(value),
        })
        .collect();
    for part in rows.chunks(ROWS) {
        ctx.store
            .mutation_manager()
            .stage_signed_log_rows(part)
            .await
            .map_err(|error| format!("a member's proposal rows could not be kept: {error}"))?;
    }
    write_mark(home, &id, &Mark::Applying { through })?;
    let _ = manifest::remove_tree(&file_of(home, &id, KEPT));
    apply_own(&ctx, client, through).await?;
    clear(home, &id)
}

/// Step 5: read this device's own entries that the relay holds after the store's position, as
/// the entries of any stream, then apply the entries its spool holds, through `through`.
async fn apply_own(ctx: &Ctx<'_>, client: &RelayClient, through: u64) -> Result<(), String> {
    let (_, streams) = incoming::run_shared(ctx, client, true).await?;
    let relay = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex))
        .map_or(0, |stream| stream.head_seq);
    let held = ctx.own_head().await?;
    if held.as_ref().is_some_and(|head| head.frozen) {
        // The stream carried an entry that is not valid. It is not read again, here or anywhere.
        return Ok(());
    }
    let held = held.map_or(0, |head| head.seq);
    if held < relay.min(through) {
        return Err(format!(
            "this device's own entries are applied through {held} and the relay holds them \
             through {relay}; the next turn reads on"
        ));
    }
    incoming::apply_spooled(ctx, client, through).await
}

/// The directory the snapshot is installed in, beside the store.
fn staging(host: &Host, database_id: &str, place: Place<'_>) -> Result<PathBuf, String> {
    match place {
        Place::Owned => Ok(
            crate::host::owned::Tables::data_dir(&host.home, database_id)
                .with_file_name("data.restore"),
        ),
        Place::Member(share) => registered_share::replica_staging(&host.home, &share.id)
            .map_err(|error| format!("the replica of this database is not available: {error}")),
    }
}
