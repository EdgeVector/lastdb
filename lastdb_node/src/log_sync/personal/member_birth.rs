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
    let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
    let streams = client.streams(database_id, publisher).await?;
    let names: Vec<String> = streams.iter().map(RelayStream::row).collect();
    let manager = store.mutation_manager();
    let heads = manager
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for ((stream, name), head) in streams.iter().zip(&names).zip(heads) {
        if head.is_some() || stream.writer != publisher {
            continue;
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
        if !matches!(verify_birth(&database, &entry), Ok(birth) if birth.owner.to_hex() == publisher)
        {
            continue;
        }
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
            .map_err(|error| {
                format!("the birth of a shared database could not be kept: {error}")
            })?;
        return Ok(Some(entry));
    }
    Ok(None)
}
