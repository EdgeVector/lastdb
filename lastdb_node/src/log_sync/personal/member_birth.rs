//! Learn the birth of a shared database this node received, once.
//!
//! The birth names the owner, and every entry that counts is the owner's. The
//! replica asks the relay for the owner's streams and reads the first entry of
//! each stream it has no head row for. The first that is a valid birth of this
//! database, by the owner the invitation named, is kept: its row and the head
//! row of its stream commit in one transaction. From then on the row answers.

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use fold_db::fold_db_core::FoldDB;
use mutation_log::{entry_hash, verify_birth, DatabaseId, SignedEntry};

use super::cited;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::registered_share::RegisteredShare;

/// The signed birth of `share`: from its row, or from the relay the first time.
/// `None` while the relay holds no birth this node may read.
pub(super) async fn learn(
    store: &FoldDB,
    client: &RelayClient,
    share: &RegisteredShare,
) -> Result<Option<SignedEntry>, String> {
    if let Some(birth) = cited::birth(store).await? {
        return Ok(Some(birth));
    }
    let database_id = share.id.as_str();
    let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
    let publisher = share.publisher.as_str();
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
        let (entries, _) = client
            .read(database_id, publisher, Some(&stream.device_id), 1, None, 1)
            .await?;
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
        let rows = [LogRow {
            key: cited::BIRTH.to_owned(),
            value: Some(serde_json::to_vec(&entry).map_err(|_| "cannot encode a birth")?),
        }];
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
