//! Exact publication state of a grant this device authored, from what it keeps of the relay's answers.

use lastdb_api::{DatabasesGrantReply, GrantPublicationState};
use mutation_log::EntryId;

use super::{chain_author, chain_error::ChainError, chain_read, personal};
use crate::host::Host;

pub(crate) async fn status(
    host: &Host,
    selector: &str,
    entry_id: &str,
    seq: u64,
) -> Result<DatabasesGrantReply, ChainError> {
    let hash = EntryId::from_hex(entry_id)
        .map_err(|_| ChainError::Invalid("entry_hash must be a 64-hex entry hash"))?;
    if seq == 0 {
        return Err(ChainError::Invalid("writer_seq must be positive"));
    }
    let id = chain_read::database_id(host, selector)?;
    let target = chain_author::owned_target(host, &id)?;
    let grant = personal::cited::named_grant(&target.store, &hash)
        .await
        .map_err(|_| ChainError::Unconfirmed)?
        .filter(|grant| {
            grant.position.signer == target.identity.signer
                && grant.position.stream == target.identity.stream
                && grant.seq == Some(seq)
        })
        .ok_or(ChainError::NotFound(
            "this device holds no grant at that hash and sequence",
        ))?;
    let identity = personal::upload_identity(
        &id,
        &grant.position.signer.to_hex(),
        &grant.position.stream.to_hex(),
    )
    .map_err(|_| ChainError::Unconfirmed)?;
    let runtime = target.store.db_ops().native_runtime();
    let checkpoint =
        tokio::task::spawn_blocking(move || runtime.accepted_upload_position(&identity))
            .await
            .map_err(|_| ChainError::Unconfirmed)?
            .map_err(|_| ChainError::Unconfirmed)?;
    let confirmed = checkpoint.map_or_else(
        || {
            let st = target.store.db_ops().native_runtime().accepted_status();
            !st.gap && !st.snapshot_required && st.acked >= seq
        },
        |position| position.seq == position.spool_through && position.seq >= seq,
    );
    let published =
        confirmed && super::direct_r2::grant_publish::on_relay(host, &id, &hash.to_hex());
    if !published {
        // Polling publication must preserve the relay's retry backoff.
        super::wake::wake_loop(&id);
    }
    let authored_at = grant.time.ok_or(ChainError::Unconfirmed)?;
    Ok(DatabasesGrantReply {
        database: id,
        entry_id: hash.to_hex(),
        seq,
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
