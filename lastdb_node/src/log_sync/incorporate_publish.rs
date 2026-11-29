//! Sign that the owner does not accept a proposal, and name a proposal in the
//! `incorporated_from` of the owner write that accepts it.

use mutation_log::{
    author_heads, decode_signature_b64url, entry_hash, DeviceHead, Hex32, IncorporatedFrom,
    SignedEntry,
};
use sha2::{Digest as _, Sha256};

use super::chain_author::{author_publisher, OwnedTarget};
use super::chain_error::ChainError;

/// The most device heads one `heads` entry names.
const HEADS_MAX: usize = 256;

/// Sign that a proposal is not accepted: a `heads` entry that cites it and names
/// the heads of the owner's device streams, `others` and this device's own. The
/// decided row `not_accepted` commits with the entry, and the inbox row goes.
pub(super) async fn decline(
    target: &OwnedTarget,
    proposal: &SignedEntry,
    mut others: Vec<DeviceHead>,
) -> Result<(), String> {
    let hash = entry_hash(proposal).map_err(|error| error.to_string())?;
    let cites = [(hash, proposal.header().lamport)];
    let signing_key = &target.identity.signing_key;
    author_publisher(target, &cites, std::slice::from_ref(proposal), move |ctx| {
        if let Some(own) = ctx.stream_head {
            others.retain(|tip| tip.device_id != ctx.device_id);
            others.push(DeviceHead {
                device_id: ctx.device_id,
                writer_seq: own.writer_seq,
                entry_hash: own.entry_hash,
            });
        }
        others.sort_by_key(|tip| tip.device_id);
        others.truncate(HEADS_MAX);
        if others.is_empty() {
            return Err(ChainError::Unconfirmed);
        }
        author_heads(&ctx, signing_key, others).map_err(|_| ChainError::Unconfirmed)
    })
    .await
    .map(|_| ())
    .map_err(|error| error.reply().message.to_owned())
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
