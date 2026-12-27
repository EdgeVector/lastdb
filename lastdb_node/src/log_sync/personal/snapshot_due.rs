//! When an owner device takes a snapshot that nobody asked for.

use std::collections::{HashMap, HashSet};

use mutation_log::{GrantBook, Grantee, NodeKey, SignerStream, SnapshotThrough};

use super::snapshot_entry::entries_since;
use super::snapshot_known as known;
use super::snapshot_state::load_last;
use super::{cited, Ctx};
use crate::log_sync::relay::RelayClient;

/// A routine snapshot is taken once this many entries have been applied across
/// all streams of this database since its last snapshot. This is the one place the number is set.
const AUTO_SNAPSHOT_ENTRIES: u64 = 25_000;

/// A new member is about to join. It installs the snapshot and then reads every entry after it,
/// one page after another, so more than one page of them is worth a fresh snapshot.
const NEW_MEMBER_ENTRIES: u64 = relay_protocol::MAX_BATCH_U32 as u64;

/// True when a snapshot is due by itself: many entries since the last one, or a new member and
/// more than a page of entries since then.
pub(super) async fn due(ctx: &Ctx<'_>, client: &RelayClient) -> Result<bool, String> {
    let last = load_last(&ctx.host.home, &ctx.database_id)?
        .filter(|last| known::same_relay(ctx, &client.base, last.relay.as_deref()));
    let Some(last) = last else {
        return Ok(entries_since(ctx, &[], 0).await? >= AUTO_SNAPSHOT_ENTRIES);
    };
    let entries = entries_since(ctx, &last.through, last.seq).await?;
    if entries >= AUTO_SNAPSHOT_ENTRIES {
        return Ok(true);
    }
    if entries <= NEW_MEMBER_ENTRIES {
        return Ok(false);
    }
    let book = cited::grant_book(&ctx.store).await?;
    Ok(has_new_member(&book, &last.through, ctx.owner_key()))
}

/// True when a grantee got its first grant after the positions of `through`. A renewal, a
/// removal or another role for a known member is not a new member.
fn has_new_member(book: &GrantBook, through: &[SnapshotThrough], owner: NodeKey) -> bool {
    let covered: HashMap<SignerStream, u64> = through
        .iter()
        .map(|at| (at.stream_id(owner), at.seq))
        .collect();
    let mut before: HashSet<Grantee> = HashSet::new();
    let mut later: HashSet<Grantee> = HashSet::new();
    for grant in book.grants() {
        let stream = SignerStream {
            signer: grant.position.signer,
            stream: grant.position.stream,
        };
        let held = covered.get(&stream).copied().unwrap_or(0);
        if grant.seq.is_some_and(|seq| seq > held) {
            later.insert(grant.body.grantee);
        } else {
            before.insert(grant.body.grantee);
        }
    }
    later.difference(&before).next().is_some()
}
