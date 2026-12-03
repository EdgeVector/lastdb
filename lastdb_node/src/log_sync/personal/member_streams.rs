//! The streams one turn of a database reads: the owner's, and those of every
//! member a grant let propose. A database with no grants has no such member.

use super::{cited, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use mutation_log::Operation;

/// What one listing found.
pub(super) struct Listed {
    pub(super) streams: Vec<RelayStream>,
    /// The members whose streams were asked for.
    pub(super) members: Vec<String>,
}

/// The members whose streams a turn reads beside the owner's: every member a grant let propose.
pub(super) async fn members(ctx: &Ctx<'_>) -> Result<Vec<String>, String> {
    let book = cited::grant_book(&ctx.store).await?;
    let proposers: std::collections::BTreeSet<_> =
        if ctx.birth_entry.database_policy().is_publisher() {
            book.proposers()
        } else {
            book.state()
                .members()
                .filter_map(|(key, role)| (role == mutation_log::Role::Write).then_some(key))
                .collect()
        };
    Ok(proposers
        .into_iter()
        .map(|key| key.to_hex())
        .filter(|key| *key != ctx.publisher_hex)
        .collect())
}

/// List the streams to read: the owner's and those of every member that may propose. An owner
/// asks a current relay for that coordinated view once, then drops writers outside the active
/// grant book. Other nodes, and older relays, keep the writer-scoped path.
pub(super) async fn list(ctx: &Ctx<'_>, client: &RelayClient) -> Result<Listed, String> {
    let members = members(ctx).await?;
    if !ctx.birth_entry.database_policy().is_publisher() {
        let listed = client.all_streams(&ctx.database_id).await;
        if client.announced_revision().is_some()
            && !relay_protocol::supports(
                client.announced_revision(),
                relay_protocol::Feature::MultiWriter,
            )
        {
            return Err("the relay does not support multi-writer databases".to_owned());
        }
        let streams = active(ctx, listed?, &members);
        return Ok(Listed { streams, members });
    }
    if !members.is_empty()
        && ctx.may(Operation::ListStreams)
        && relay_protocol::supports(
            client.announced_revision(),
            relay_protocol::Feature::WriterQualifiedStreams,
        )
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
