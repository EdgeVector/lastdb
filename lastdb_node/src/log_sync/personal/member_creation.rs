//! Learn the creation of a shared database, once: on a member's replica, and on an
//! owner device that joined the database by id.
//!
//! The creation names the owner, and every entry that counts is the owner's. The
//! store asks the relay for the owner's streams and reads the first entry of
//! each stream it has no head row for. The first that is a valid creation of this
//! database, by the owner the invitation (or this node's key) names, is kept:
//! its row and the head row of its stream commit in one transaction. From then
//! on the row answers.

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::fold_db_core::FoldDB;
use mutation_log::{verify_creation, DatabaseId, SignedEntry};

use super::cited;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};

/// The most streams one search for a creation reads the first entry of.
const MAX_CREATION_CANDIDATES: usize = 256;

/// The signed creation of `database_id` by `owner` (hex): from its row, or from the
/// relay the first time. `None` while the relay holds no creation this node may read.
pub(super) async fn learn(
    store: &FoldDB,
    client: &RelayClient,
    database_id: &str,
    owner: &str,
) -> Result<Option<SignedEntry>, String> {
    if let Some(creation) = cited::creation(store).await? {
        return Ok(Some(creation));
    }
    let streams = client.streams(database_id, owner).await?;
    let names: Vec<String> = streams.iter().map(RelayStream::row).collect();
    let manager = store.mutation_manager();
    let heads = manager
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    // A stream the store holds a head row for is not the creation stream.
    let skip: Vec<bool> = heads.iter().map(Option::is_some).collect();
    let Some((at, entry)) = fetch(client, database_id, owner, &streams, &skip).await? else {
        return Ok(None);
    };
    let name = names.get(at).ok_or("the creation stream has no name")?;
    let hash = entry.id();
    let next = ReplayStreamHead {
        seq: 1,
        hash: hash.to_hex(),
        time_ms: entry.header().time_ms,
        paused: false,
    };
    let rows = [cited::creation_row(&entry)];
    manager
        .write_replay_at_head(name, &next, manager.stage_signed_log_rows(&rows))
        .await
        .map_err(|error| format!("the creation of a shared database could not be kept: {error}"))?;
    Ok(Some(entry))
}

/// The half of [`learn`] that needs no store: ask the relay for the first entry of each
/// stream of `owner` in `streams`, and give the first that is a valid creation of this
/// database by that owner, with the place of its stream in `streams`. `skip[i]`: the stream
/// `i` is not asked. `None` while the relay holds no such creation.
pub(super) async fn fetch(
    client: &RelayClient,
    database_id: &str,
    owner: &str,
    streams: &[RelayStream],
    skip: &[bool],
) -> Result<Option<(usize, SignedEntry)>, String> {
    let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
    let mut asked = 0usize;
    for (at, stream) in streams.iter().enumerate() {
        if skip.get(at).copied().unwrap_or(false) || stream.writer != owner {
            continue;
        }
        // A relay may list any number of streams, and each one asked costs a request. A real
        // database has one creation stream, and a few more devices, so this is far above need.
        asked += 1;
        if asked > MAX_CREATION_CANDIDATES {
            return Err(format!(
                "the relay lists more than {MAX_CREATION_CANDIDATES} streams that could hold the creation of this database"
            ));
        }
        let (entries, _) = match client
            .read(database_id, owner, Some(&stream.stream), 1, None, 1)
            .await
        {
            Ok(read) => read,
            // The relay dropped the first entries of this stream after a snapshot. The creation
            // stream keeps its creation, so this is not it.
            Err(error) if error.message.contains(BEHIND_THE_TRIM) => continue,
            Err(error) => return Err(error.into()),
        };
        let Some(entry) = entries.into_iter().next() else {
            continue;
        };
        if entry.header().stream.to_hex() != stream.stream {
            continue;
        }
        if matches!(verify_creation(&database, &entry), Ok(creation) if creation.owner.to_hex() == owner)
        {
            return Ok(Some((at, entry)));
        }
    }
    Ok(None)
}
