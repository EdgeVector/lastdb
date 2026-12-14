//! Sign that the owner does not accept a proposal.

use mutation_log::{author_heads, DeviceHead, SignedEntry};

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
    let hash = proposal.id();
    let cites = [(hash, proposal.header().time)];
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
    .map_err(|error| error.reply().message.into_owned())
}
