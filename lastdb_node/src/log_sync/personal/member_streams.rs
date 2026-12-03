//! The streams one turn of a database reads: the owner's, and those of every
//! member a grant let deposit on its own stream. A database with no grants has
//! no such member.

use super::{cited, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use mutation_log::Operation;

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
        .filter(|key| *key != ctx.publisher_hex)
        .collect())
}

/// List the streams to read: the owner's and those of every member that may
/// deposit. On revision 7+ (grant-only ListStreams for every reader), one
/// whole-database listing covers the turn. Older relays keep the writer-scoped
/// path: their ListStreams answer is still owner-only.
pub(super) async fn list(ctx: &Ctx<'_>, client: &RelayClient) -> Result<Listed, String> {
    let book = cited::grant_book(&ctx.store).await?;
    let members = members(ctx).await?;
    if !members.is_empty()
        && ctx.admits(&book, Operation::ListStreams)
        && client.announced_revision().unwrap_or(0) >= 7
    {
        let streams = active(ctx, client.all_streams(&ctx.database_id).await?, &members);
        return Ok(Listed { streams, members });
    }
    let mut streams = client.streams(&ctx.database_id, &ctx.publisher_hex).await?;
    for writer in &members {
        streams.extend(client.streams(&ctx.database_id, writer).await?);
    }
    Ok(Listed { streams, members })
}

/// Keep precisely the writers this turn would have asked separately. A whole-database listing
/// also contains expired writers, which an active shared-database turn must not read.
fn active(ctx: &Ctx<'_>, streams: Vec<RelayStream>, members: &[String]) -> Vec<RelayStream> {
    streams
        .into_iter()
        .filter(|stream| {
            stream.writer == ctx.publisher_hex
                || members.iter().any(|member| member == &stream.writer)
        })
        .collect()
}
