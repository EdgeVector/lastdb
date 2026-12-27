//! Apply a verified direct-R2 file through the existing atomic mutation path.

use cloud_log_storage::{BundleCursor, DecodedBundle};

use super::{apply_entry, Applied, Cursor};
use crate::log_sync::personal::Ctx;
use crate::log_sync::relay::RelayClient;
use crate::log_sync::stream_reader::StreamReader;

/// Apply only the suffix not already committed in the native store.
/// A blocked entry leaves the physical file cursor where it was.
///
/// `client` is the enrolled DEV relay used for B2 attachment traffic. Direct
/// homes keep [`crate::host::Host::relay_base_url`] at `None`, so callers pass
/// the explicit attachment relay URL rather than discovering it from the host.
pub(in crate::log_sync::personal) async fn apply_direct_bundle(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    bundle: &DecodedBundle,
) -> Result<Option<BundleCursor>, String> {
    let first = bundle.entries.first().ok_or("direct R2 bundle is empty")?;
    let header = first.header();
    let writer = header.signer.to_hex();
    let stream = header.stream.to_hex();
    if writer != ctx.owner_hex || header.database_id != ctx.database {
        return Err("direct R2 proof accepts only verified owner streams".into());
    }
    let name = format!("{writer}:{stream}");
    let head = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(std::slice::from_ref(&name))
        .await
        .map_err(|_| "cannot read the native direct R2 replay head")?
        .pop()
        .flatten();
    if head.as_ref().is_some_and(|head| head.paused) {
        return Ok(None);
    }
    let held = head.as_ref().map_or(0, |head| head.seq);
    let before = header
        .seq
        .checked_sub(1)
        .ok_or("zero direct R2 mutation sequence")?;
    let skip = if held == before {
        if head
            .as_ref()
            .is_some_and(|h| h.hash != header.prev.to_hex())
        {
            return Err("direct R2 first mutation does not follow the native head".into());
        }
        0
    } else {
        let (at, entry) = bundle
            .entries
            .iter()
            .enumerate()
            .find(|(_, entry)| entry.header().seq == held)
            .ok_or("the native replay position is outside this direct R2 file")?;
        if head.as_ref().is_none_or(|h| h.hash != entry.id().to_hex()) {
            return Err("the native replay hash conflicts with the direct R2 file".into());
        }
        at + 1
    };
    let mut cursor = Cursor {
        // This reader only supplies the stream identity. It is not used for fetching.
        reader: StreamReader::new(&writer, &stream, 1, Some(0)),
        name,
        head,
        spooled: None,
        checked: super::check_ahead::Checked::default(),
    };
    // Independent R2 files have no global ordering. A declaration may be in
    // a different stream's next file. Defer missing schemas without consuming
    // the file, just as when an earlier stream is waiting in a relay pass.
    let mut applied = Applied {
        paused_earlier: true,
        ..Applied::default()
    };
    for entry in &bundle.entries[skip..] {
        if !apply_entry(ctx, Some(client), &mut cursor, entry, &mut applied).await?
            || cursor.head.as_ref().is_some_and(|head| head.paused)
            || !applied.held.is_empty()
        {
            return Ok(None);
        }
    }
    let next = bundle.next();
    if !cursor.head.as_ref().is_some_and(|head| {
        head.seq.checked_add(1) == Some(next.next_mutation_seq)
            && head.hash == next.previous.to_hex()
    }) {
        return Err("native store did not confirm the complete direct R2 bundle".into());
    }
    Ok(Some(next))
}
