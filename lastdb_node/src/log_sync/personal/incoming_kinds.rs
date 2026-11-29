//! What a verified entry of a shared database this node received leaves in the
//! replica's rows, by kind. The rows commit with the head row of the entry.
//!
//! Owner streams:
//! - `grant`: a cited row and a grant row.
//! - direct `data`: applied as a record or schema write (`incoming`). One that
//!   accepts a proposal of this node marks it `published`.
//! - `heads`: a decision. Each proposal of this node it cites is `not_accepted`.
//! - `relays`: the relay list row. `snapshot` and `blob_delete`: the head row only.
//!
//! Member streams: a proposal leaves only its cited stub. The replica never opens
//! it: a proposal is sealed to the owner and counts for nothing.

use std::collections::HashMap;

use fold_db::fold_db_core::mutation_manager::LogRow;
use mutation_log::{AcceptedMeta, EntryHash, SignedEntry};

use super::{cited, Ctx};

/// The signed-log rows that the verified `entry` (hash `hash`) writes. `cites`
/// holds the entries it cites.
pub(super) fn rows(
    ctx: &Ctx<'_>,
    entry: &SignedEntry,
    hash: &EntryHash,
    cites: &HashMap<EntryHash, AcceptedMeta>,
) -> Result<Vec<LogRow>, String> {
    let owner = ctx.birth_entry.header().node_key;
    if entry.header().node_key != owner {
        // A member's proposal: later owner entries cite it.
        let meta = AcceptedMeta::of(entry.clone(), false);
        return Ok(vec![cited::cited_row(hash, &meta)?]);
    }
    match entry {
        SignedEntry::Grant { .. } => {
            let meta = AcceptedMeta::of(entry.clone(), true);
            Ok(vec![
                cited::cited_row(hash, &meta)?,
                cited::grant_row(hash, &meta)?,
            ])
        }
        SignedEntry::Data { body, .. } => Ok(body
            .incorporated_from
            .as_ref()
            .and_then(|from| {
                entry.header().seen_heads.iter().find(|seen| {
                    cites
                        .get(*seen)
                        .is_some_and(|meta| meta.proposal.as_ref() == Some(from))
                })
            })
            .filter(|_| {
                own(
                    ctx,
                    body.incorporated_from.as_ref().map(|from| from.node_key),
                )
            })
            .map(|proposal| cited::decided_row(proposal, "published"))
            .into_iter()
            .collect()),
        SignedEntry::Heads { header, .. } => Ok(header
            .seen_heads
            .iter()
            .filter(|seen| {
                cites.get(*seen).is_some_and(|meta| {
                    meta.proposal
                        .as_ref()
                        .is_some_and(|proposal| own(ctx, Some(proposal.node_key)))
                })
            })
            .map(|proposal| cited::decided_row(proposal, "not_accepted"))
            .collect()),
        SignedEntry::Relays { body, .. } => Ok(vec![LogRow {
            key: cited::RELAYS.to_owned(),
            value: Some(
                serde_json::to_vec(&body.relays).map_err(|_| "cannot encode a relay list")?,
            ),
        }]),
        _ => Ok(Vec::new()),
    }
}

/// True for this node's key.
fn own(ctx: &Ctx<'_>, key: Option<mutation_log::NodeKey>) -> bool {
    key == Some(ctx.identity.node_key)
}
