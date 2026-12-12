//! Exact publication state of a grant this device authored, from durable local acknowledgements.

use lastdb_api::{DatabasesGrantReply, GrantPublicationState};
use mutation_log::EntryHash;

use super::{chain_author, chain_error::ChainError, chain_read, personal};
use crate::host::Host;

pub(crate) async fn status(
    host: &Host,
    selector: &str,
    entry_hash: &str,
    writer_seq: u64,
    user_hash: String,
) -> Result<DatabasesGrantReply, ChainError> {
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
    let published = checkpoint.map_or_else(
        || {
            let st = target.store.db_ops().native_runtime().accepted_status();
            !st.gap && !st.snapshot_required && st.acked >= writer_seq
        },
        |position| {
            position.writer_seq == position.spool_through && position.writer_seq >= writer_seq
        },
    );
    if !published {
        // Polling publication must preserve the relay's retry backoff.
        super::wake::wake_loop(&id);
    }
    let authored_at = grant.authored_at_ms.ok_or(ChainError::Unconfirmed)?;
    Ok(DatabasesGrantReply {
        ok: true,
        user_hash,
        database_id: id,
        entry_hash: hash.to_hex(),
        writer_seq,
        role: chain_read::api_role(grant.body.role),
        until_ms: grant.body.until_ms,
        period_ms: grant.body.until_ms.saturating_sub(authored_at),
        renew_until_ms: grant.body.renew_until_ms,
        status: Some(if published {
            GrantPublicationState::Published
        } else {
            GrantPublicationState::Pending
        }),
    })
}
