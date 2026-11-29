//! The streams one member turn reads: the owner's, and those of every member a
//! grant let propose.
//!
//! The relay lists a writer's streams only to a reader it lets read them. After
//! the owner revokes this node, the listing is refused, but the relay still
//! serves the owner streams that carry the revoke. So a refused owner listing
//! is read instead from the owner devices that signed this node's grants, each
//! to its end ([`UNLISTED`]), and a refused member listing is skipped. The
//! refusal is an error unless those streams then hold this node's revoke
//! ([`revoked`]).

use std::collections::BTreeSet;

use mutation_log::Role;

use super::{cited, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// The head of a stream the relay did not list: it is read to its end.
pub(super) const UNLISTED: u64 = u64::MAX;

/// What one listing found.
pub(super) struct Listed {
    pub(super) streams: Vec<RelayStream>,
    /// The number of member writers whose streams were asked for.
    pub(super) writers: usize,
    /// The first listing the relay refused.
    pub(super) refused: Option<String>,
}

/// List the streams to read.
pub(super) async fn list(ctx: &Ctx<'_>, client: &RelayClient) -> Result<Listed, String> {
    let proposers = cited::proposers(&ctx.store).await?;
    let mut refused = None;
    let mut streams = match client.streams(&ctx.database_id, &ctx.publisher_hex).await {
        Ok(streams) => streams,
        Err(err) if forbidden(&err) => {
            refused = Some(err);
            owner_devices(ctx).await?
        }
        Err(err) => return Err(err),
    };
    for writer in proposers.iter().filter(|key| **key != ctx.publisher_hex) {
        match client.streams(&ctx.database_id, writer).await {
            Ok(listed) => streams.extend(listed),
            Err(err) if forbidden(&err) => {
                refused.get_or_insert(err);
            }
            Err(err) => return Err(err),
        }
    }
    Ok(Listed {
        streams,
        writers: proposers.len(),
        refused,
    })
}

/// True once the grants this node holds revoke it.
pub(super) async fn revoked(ctx: &Ctx<'_>) -> Result<bool, String> {
    let grants = cited::grant_state(&ctx.store).await?;
    let node = ctx.identity.node_key;
    let revoked = grants
        .members()
        .any(|(key, role)| key == node && role == Role::Revoked);
    Ok(revoked)
}

/// The owner devices that signed a grant this node holds, as unlisted streams.
async fn owner_devices(ctx: &Ctx<'_>) -> Result<Vec<RelayStream>, String> {
    let owner = ctx.birth_entry.header().node_key;
    let devices: BTreeSet<String> = cited::grant_devices(&ctx.store, owner).await?;
    Ok(devices
        .into_iter()
        .map(|device_id| RelayStream {
            writer: ctx.publisher_hex.clone(),
            device_id,
            head_seq: UNLISTED,
            head_hash: String::new(),
        })
        .collect())
}

fn forbidden(err: &str) -> bool {
    err.contains("HTTP 403")
}
