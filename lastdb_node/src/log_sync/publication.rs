//! Exact publication state of a grant this device authored, from durable local acknowledgements.

use lastdb_api::DatabasesPublicationReply;
use mutation_log::EntryHash;

use super::{chain_author, chain_error::ChainError, chain_read, personal};
use crate::host::Host;

pub(crate) async fn status(
    host: &Host,
    selector: &str,
    entry_hash: &str,
    writer_seq: u64,
    user_hash: String,
) -> Result<DatabasesPublicationReply, ChainError> {
    let hash = EntryHash::from_hex(entry_hash)
        .map_err(|_| ChainError::Invalid("entry_hash must be a 64-hex entry hash"))?;
    if writer_seq == 0 {
        return Err(ChainError::Invalid("writer_seq must be positive"));
    }
    let id = chain_read::database_id(host, selector)?;
    let target = chain_author::owned_target(host, &id)?;
    let grant = personal::cited::named_grant(&target.store, &hash)
        .await
        .map_err(|_| ChainError::Unconfirmed)?
        .filter(|grant| {
            grant.position.node_key == target.identity.node_key
                && grant.position.device_id == target.identity.device_id
                && grant.writer_seq == Some(writer_seq)
        })
        .ok_or(ChainError::NotFound(
            "this device holds no grant at that hash and sequence",
        ))?;
    let identity = personal::upload_identity(
        &id,
        &grant.position.node_key.to_hex(),
        &grant.position.device_id.to_hex(),
    )
    .map_err(|_| ChainError::Unconfirmed)?;
    let runtime = target.store.db_ops().native_runtime();
    let checkpoint =
        tokio::task::spawn_blocking(move || runtime.accepted_upload_position(&identity))
            .await
            .map_err(|_| ChainError::Unconfirmed)?
            .map_err(|_| ChainError::Unconfirmed)?;
    let published = checkpoint.is_some_and(|position| {
        position.writer_seq == position.spool_through && position.writer_seq >= writer_seq
    });
    if !published {
        super::wake::wake_retry_database(&id);
    }
    Ok(DatabasesPublicationReply {
        ok: true,
        user_hash,
        database_id: id,
        entry_hash: hash.to_hex(),
        writer_seq,
        status: if published { "published" } else { "pending" }.into(),
    })
}
