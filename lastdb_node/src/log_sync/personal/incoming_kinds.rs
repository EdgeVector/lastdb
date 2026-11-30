//! What a verified entry of a shared database leaves in the store's rows, by
//! kind. The rows commit with the head row of the entry. An owner device and a
//! member's replica run the same rules (`cited`); the inbox is an owner device's.
//!
//! Owner streams (another owner device, on an owner device):
//! - `grant`: a cited row and a grant row.
//! - direct `data`: applied as a record or schema write (`incoming`). One that
//!   accepts a proposal marks it `published`: on a member, only a proposal of
//!   this node; on an owner device, every proposal, which also leaves the inbox.
//! - `heads`: a decision. Each proposal it cites is `not_accepted`, by the same
//!   rule, and the device heads row is kept.
//! - `relays`: the relay list row. `snapshot` and `blob_delete`: the head row only.
//!
//! Member streams: a proposal leaves its cited stub, which later owner entries
//! cite. On an owner device it also enters the inbox, whole, to be decided. A
//! member never opens it: a proposal is sealed to the owner.

use std::collections::HashMap;

use fold_db::fold_db_core::mutation_manager::LogRow;
use mutation_log::{AcceptedMeta, EntryHash, NodeKey, Operation, SignedEntry};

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
        let mut rows = vec![cited::cited_row(hash, &meta)?];
        if ctx.may(Operation::DepositSegment) {
            rows.push(cited::inbox_row(entry, hash)?);
        }
        return Ok(rows);
    }
    match entry {
        SignedEntry::Grant { .. } => {
            let meta = AcceptedMeta::of(entry.clone(), true);
            Ok(vec![
                cited::cited_row(hash, &meta)?,
                cited::grant_row(hash, &meta)?,
            ])
        }
        SignedEntry::Data { body, .. } => {
            let Some(from) = body.incorporated_from.as_ref() else {
                return Ok(Vec::new());
            };
            let accepted = entry.header().seen_heads.iter().find_map(|seen| {
                cites
                    .get(seen)
                    .filter(|meta| meta.proposal.as_ref() == Some(from))
                    .map(|meta| (seen, meta))
            });
            Ok(accepted
                .filter(|_| decides_for(ctx, from.node_key))
                .map(|(proposal, meta)| decision(ctx, proposal, meta, "published"))
                .into_iter()
                .flatten()
                .collect())
        }
        SignedEntry::Heads { header, body, .. } => {
            let mut rows: Vec<LogRow> = header
                .seen_heads
                .iter()
                .filter_map(|seen| {
                    let meta = cites.get(seen)?;
                    let proposer = meta.proposal.as_ref()?.node_key;
                    decides_for(ctx, proposer).then(|| decision(ctx, seen, meta, "not_accepted"))
                })
                .flatten()
                .collect();
            rows.push(cited::heads_row(&body.publisher_heads)?);
            Ok(rows)
        }
        SignedEntry::Relays { body, .. } => Ok(vec![cited::relays_row(&body.relays)?]),
        _ => Ok(Vec::new()),
    }
}

/// True when this node keeps the decision on a proposal of `proposer`: an owner
/// device keeps every decision, a member only those on its own proposals.
fn decides_for(ctx: &Ctx<'_>, proposer: NodeKey) -> bool {
    ctx.may(Operation::DepositSegment) || proposer == ctx.identity.node_key
}

/// The decided row of `proposal`, and on an owner device the deletion of its inbox row.
fn decision(
    ctx: &Ctx<'_>,
    proposal: &EntryHash,
    meta: &AcceptedMeta,
    outcome: &str,
) -> Vec<LogRow> {
    let mut rows = vec![cited::decided_row(proposal, outcome)];
    if ctx.may(Operation::DepositSegment) {
        rows.push(cited::inbox_delete(meta.position.lamport, proposal));
    }
    rows
}
