//! Sign that the publisher does not accept a proposal, and name a proposal in
//! the `incorporated_from` of the owner write that accepts it.

use mutation_log::{author_heads, decode_signature_b64url, Hex32, IncorporatedFrom, SignedEntry};
use sha2::{Digest as _, Sha256};

use super::chain_author::AuthorIdentity;
use super::chain_author::{self, Target};
use super::chain_error::ChainError;
use super::history_store::HistoryMap;
use crate::host::Host;

/// Sign that a proposal is not accepted: a `heads` entry that cites it. The
/// caller holds the database's write lock.
pub(super) async fn decline(
    host: &Host,
    histories: &HistoryMap,
    database_id: &str,
    identity: &AuthorIdentity,
    proposal: &SignedEntry,
) -> Result<(), String> {
    let target = Target {
        home: &host.home,
        database_id,
        identity,
    };
    // The decided row `not_accepted` and the proposal's cited row commit with the entry.
    let declined = std::slice::from_ref(proposal);
    chain_author::author_publisher_locked(host, histories, &target, declined, |mut ctx, history| {
        if let Some((hash, lamport)) = history.birth_entry() {
            ctx.cite(hash, lamport);
        }
        cite_proposal(&mut ctx, proposal).map_err(|_| ChainError::Unconfirmed)?;
        author_heads(&ctx, &identity.signing_key, history.publisher_stream_tips())
            .map_err(|_| ChainError::Unconfirmed)
    })
    .await
    .map(|_| ())
    .map_err(|e| e.reply().message.to_owned())
}

fn cite_proposal(ctx: &mut mutation_log::AuthorCtx, proposal: &SignedEntry) -> Result<(), String> {
    ctx.cite(
        mutation_log::entry_hash(proposal).map_err(|e| e.to_string())?,
        proposal.header().lamport,
    );
    Ok(())
}

pub(super) fn citation(proposal: &SignedEntry) -> Result<IncorporatedFrom, String> {
    let header = proposal.header();
    let sig = decode_signature_b64url(&header.signature).map_err(|e| e.to_string())?;
    let digest = Sha256::digest(sig);
    Ok(IncorporatedFrom {
        node_key: header.node_key,
        device_id: header.device_id,
        writer_seq: header.writer_seq,
        signature_sha256: Hex32::from_bytes(digest.into()),
    })
}
