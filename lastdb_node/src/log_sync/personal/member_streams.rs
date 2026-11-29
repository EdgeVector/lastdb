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

/// List the streams to read.
pub(super) async fn list(ctx: &Ctx<'_>, client: &RelayClient) -> Result<Listed, String> {
    let proposers = cited::proposers(&ctx.store).await?;
    let mut streams = client.streams(&ctx.database_id, &ctx.publisher_hex).await?;
    for writer in proposers.iter().filter(|key| **key != ctx.publisher_hex) {
        streams.extend(client.streams(&ctx.database_id, writer).await?);
    }
    Ok(Listed {
        streams,
        writers: proposers.len(),
    })
}
