//! The streams one turn of a shared database reads: the owner's, and those of
//! every member a grant let propose.

use super::{cited, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// What one listing found.
pub(super) struct Listed {
    pub(super) streams: Vec<RelayStream>,
    /// The number of member writers whose streams were asked for.
    pub(super) writers: usize,
}

/// The members whose streams a turn reads beside the owner's: every member a grant let propose.
pub(super) async fn members(ctx: &Ctx<'_>) -> Result<Vec<String>, String> {
    let proposers = cited::proposers(&ctx.store).await?;
    Ok(proposers
        .into_iter()
        .filter(|key| *key != ctx.publisher_hex)
        .collect())
}

/// List the streams to read: the owner's first. The relay lists the streams of one writer in
/// one call, so a listing is one call for the owner and one for each member.
pub(super) async fn list(ctx: &Ctx<'_>, client: &RelayClient) -> Result<Listed, String> {
    let members = members(ctx).await?;
    let mut streams = client.streams(&ctx.database_id, &ctx.publisher_hex).await?;
    for writer in &members {
        streams.extend(client.streams(&ctx.database_id, writer).await?);
    }
    Ok(Listed {
        streams,
        writers: members.len(),
    })
}
