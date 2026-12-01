//! Learn the birth of a shared database, once: on a member's replica, and on an
//! owner device that joined the database by id.
//!
//! The birth names the owner, and every entry that counts is the owner's. The
//! store asks the relay for the owner's streams and reads the first entry of
//! each stream it has no head row for. The first that is a valid birth of this
//! database, by the owner the invitation (or this node's key) names, is kept:
//! its row and the head row of its stream commit in one transaction. From then
//! on the row answers.

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::fold_db_core::FoldDB;
use mutation_log::{entry_hash, verify_birth, DatabaseId, SignedEntry};

use super::cited;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};

/// The most streams one search for a birth reads the first entry of.
const MAX_BIRTH_CANDIDATES: usize = 256;

/// The signed birth of `database_id` by `publisher` (hex): from its row, or from the
/// relay the first time. `None` while the relay holds no birth this node may read.
pub(super) async fn learn(
    store: &FoldDB,
    client: &RelayClient,
    database_id: &str,
    publisher: &str,
) -> Result<Option<SignedEntry>, String> {
    if let Some(birth) = cited::birth(store).await? {
        return Ok(Some(birth));
    }
    let streams = client.streams(database_id, publisher).await?;
    let names: Vec<String> = streams.iter().map(RelayStream::row).collect();
    let manager = store.mutation_manager();
    let heads = manager
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    // A stream the store holds a head row for is not the birth stream.
    let skip: Vec<bool> = heads.iter().map(Option::is_some).collect();
    let Some((at, entry)) = fetch(client, database_id, publisher, &streams, &skip).await? else {
        return Ok(None);
    };
    let name = names.get(at).ok_or("the birth stream has no name")?;
    let hash = entry_hash(&entry).map_err(|error| error.to_string())?;
    let next = ReplayStreamHead {
        seq: 1,
        hash: hash.to_hex(),
        order: entry.header().lamport,
        frozen: false,
    };
    let rows = [cited::birth_row(&entry)?];
    manager
        .write_replay_at_head(name, &next, manager.stage_signed_log_rows(&rows))
        .await
        .map_err(|error| format!("the birth of a shared database could not be kept: {error}"))?;
    Ok(Some(entry))
}

/// The half of [`learn`] that needs no store: ask the relay for the first entry of each
/// stream of `publisher` in `streams`, and give the first that is a valid birth of this
/// database by that owner, with the place of its stream in `streams`. `skip[i]`: the stream
/// `i` is not asked. `None` while the relay holds no such birth.
pub(super) async fn fetch(
    client: &RelayClient,
    database_id: &str,
    publisher: &str,
    streams: &[RelayStream],
    skip: &[bool],
) -> Result<Option<(usize, SignedEntry)>, String> {
    let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
    let mut asked = 0usize;
    for (at, stream) in streams.iter().enumerate() {
        if skip.get(at).copied().unwrap_or(false) || stream.writer != publisher {
            continue;
        }
        // A relay may list any number of streams, and each one asked costs a request. A real
        // database has one birth stream, and a few more devices, so this is far above need.
        asked += 1;
        if asked > MAX_BIRTH_CANDIDATES {
            return Err(format!(
                "the relay lists more than {MAX_BIRTH_CANDIDATES} streams that could hold the birth of this database"
            ));
        }
        let (entries, _) = match client
            .read(database_id, publisher, Some(&stream.device_id), 1, None, 1)
            .await
        {
            Ok(read) => read,
            // The relay dropped the first entries of this stream after a snapshot. The birth
            // stream keeps its birth, so this is not it.
            Err(error) if error.contains(BEHIND_THE_TRIM) => continue,
            Err(error) => return Err(error),
        };
        let Some(entry) = entries.into_iter().next() else {
            continue;
        };
        if entry.header().device_id.to_hex() != stream.device_id {
            continue;
        }
        if matches!(verify_birth(&database, &entry), Ok(birth) if birth.owner.to_hex() == publisher)
        {
            return Ok(Some((at, entry)));
        }
    }
    Ok(None)
}
