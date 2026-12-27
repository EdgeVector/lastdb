//! Apply available bundles for a public direct-R2 reader.

use std::path::Path;

use cloud_log_storage::{
    BundleCursor, BundleKind, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX,
};
use mutation_log::{EntryId, NodeKey, StreamId};

use super::link::PublicLink;
use crate::log_sync::direct_r2::metrics::{record, Event};
use crate::log_sync::direct_r2::{DirectRead, OwnerProgress};
use crate::log_sync::personal::incoming;
use crate::log_sync::personal::Ctx;
use crate::log_sync::relay::RelayClient;

/// One pass over the verified roster.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct CatchUp {
    pub received: bool,
    pub blocked: bool,
}

/// Poll and apply at most one file per registered stream. The owner's entries cite the
/// member writes they accept, so a reader needs the member streams too. A blocked
/// dependency keeps its file cursor and the remaining streams still run.
///
/// # Errors
/// Refuses transport or verification failures.
pub(super) async fn catch_up_streams(
    ctx: &Ctx<'_>,
    link: &PublicLink,
    read: &DirectRead,
    roster: &StreamRegistry,
    progress: &mut OwnerProgress,
    cursor_file: &Path,
) -> Result<CatchUp, String> {
    let client = RelayClient::for_host(ctx.host, &link.attachment_relay)?;
    let mut outcome = CatchUp::default();
    for stream in &roster.streams {
        let cursor = cursor_of(ctx, progress, stream)?;
        let (owner, key) = (&link.locator, &link.content_key);
        let file = if stream.stream_kind == BundleKind::Proposal {
            read.poll_proposal(owner, &roster.generation, key, cursor)
                .await?
        } else {
            read.poll_bundle(owner, &roster.generation, key, cursor)
                .await?
        };
        let Some(file) = file else {
            continue;
        };
        match incoming::direct::apply_direct_bundle(ctx, &client, &file).await? {
            Some(next) => {
                save_progress(progress, cursor_file, next)?;
                record(Event::Applied);
                outcome.received = true;
            }
            None => {
                // Missing schema or paused head: keep the cursor and try other streams.
                outcome.blocked = true;
            }
        }
    }
    Ok(outcome)
}

fn cursor_of(
    ctx: &Ctx<'_>,
    progress: &OwnerProgress,
    stream: &cloud_log_storage::RegisteredStream,
) -> Result<BundleCursor, String> {
    let signer = NodeKey::from_hex(&stream.signer).map_err(|_| "bad direct R2 signer")?;
    let stream_id = StreamId::from_hex(&stream.stream).map_err(|_| "bad direct R2 stream")?;
    let (file, mutation, previous) = match progress.streams.get(&stream.stream) {
        Some(held) if held.stream == stream.stream => (
            held.next_bundle_index,
            held.next_mutation_seq,
            match &held.last_entry_id {
                Some(id) => EntryId::from_hex(id).map_err(|_| "bad direct R2 saved predecessor")?,
                None => EntryId::from_bytes([0; 32]),
            },
        ),
        Some(_) => return Err("direct R2 saved cursor names the wrong stream".into()),
        None => (
            FIRST_BUNDLE_INDEX,
            stream.first_mutation_seq,
            EntryId::from_bytes([0; 32]),
        ),
    };
    Ok(BundleCursor {
        database: ctx.database,
        signer,
        stream: stream_id,
        next_bundle_index: file,
        next_mutation_seq: mutation,
        previous,
    })
}

fn save_progress(
    progress: &mut OwnerProgress,
    path: &Path,
    next: BundleCursor,
) -> Result<(), String> {
    let mut updated = progress.clone();
    let stream = next.stream.to_hex();
    updated.streams.insert(
        stream.clone(),
        SnapshotCursor {
            stream,
            next_bundle_index: next.next_bundle_index,
            next_mutation_seq: next.next_mutation_seq,
            last_entry_id: Some(next.previous.to_hex()),
        },
    );
    updated.persist(path)?;
    *progress = updated;
    Ok(())
}
