//! The streams one turn of a database reads: the owner's, and those of every
//! member a grant let deposit on its own stream. A database with no grants has
//! no such member.

use super::{cited, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// What one listing found.
pub(super) struct Listed {
    pub(super) streams: Vec<RelayStream>,
    /// The members whose streams were asked for.
    pub(super) members: Vec<String>,
}

/// The members whose streams a turn reads beside the owner's: every member a
/// grant let propose or publish directly.
pub(super) async fn members(ctx: &Ctx<'_>) -> Result<Vec<String>, String> {
    let book = cited::grant_book(&ctx.store).await?;
    Ok(book
        .proposers()
        .into_iter()
        .map(|key| key.to_hex())
        .filter(|key| *key != ctx.owner_hex)
        .collect())
}

/// List the streams to read: the owner's and those of every member that may
/// deposit. Grant-only ListStreams admits every reader, so one whole-database
/// listing covers the turn.
pub(super) async fn list(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<Listed, crate::log_sync::relay::CallError> {
    let members = members(ctx).await?;
    let streams = active(ctx, client.all_streams(&ctx.database_id).await?, &members);
    Ok(Listed { streams, members })
}

/// Keep precisely the writers this turn would have asked separately. A whole-database listing
/// also contains expired writers, which an active shared-database turn must not read.
fn active(ctx: &Ctx<'_>, streams: Vec<RelayStream>, members: &[String]) -> Vec<RelayStream> {
    streams
        .into_iter()
        .filter(|stream| {
            stream.writer == ctx.owner_hex || members.iter().any(|member| member == &stream.writer)
        })
        .collect()
}
