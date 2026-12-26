//! A direct data entry in the receive path: open its sealed content, fetch its file, apply it.

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use mutation_log::{DataBody, EntryHeader, NodeKey, SealOpener};

use super::super::body::{self, Change};
use super::super::{apply, Ctx};
use super::file::{self, invalid_file_reason};
use super::gap::ReadFailure;
use super::{pause, Cursor};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// Outcome of opening and applying a direct data entry.
pub(super) enum DataStep {
    Applied,
    /// The stream was paused.
    Stopped,
    /// The stream was deferred until the next turn (e.g. `MissingBlob`).
    Deferred,
    /// The entry waits on state not held yet (such as an owner schema); stop this
    /// cursor and allow another listing pass in this turn.
    Wait,
    /// The sealed content is of a kind this build does not know.
    NotUnderstood(String),
}

/// What opening the sealed content of a direct data entry gave.
pub(super) enum Opened {
    Change(Change, bool),
    /// The content is damage, and the stream was paused.
    Paused,
    /// The content is of a kind this build does not know.
    NotUnderstood(String),
}

/// Open, parse, and validate a direct data entry's sealed payload. An invalid payload freezes
/// the stream; content of a kind this build does not know does not.
async fn open_direct_change(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    header: &EntryHeader,
    data: &DataBody,
    proposer: Option<NodeKey>,
) -> Result<Opened, String> {
    let Some(plain) = ctx.sealer.open(header, &data.payload) else {
        pause(ctx, cursor, "a payload does not open").await?;
        return Ok(Opened::Paused);
    };
    if let Some(what) = body::not_understood(&plain) {
        return Ok(Opened::NotUnderstood(what));
    }
    let Ok(accepted) = body::parse(&plain) else {
        pause(ctx, cursor, "a payload is not an accepted write").await?;
        return Ok(Opened::Paused);
    };
    let retain_frame = body::has_additive_members(&plain);
    let Ok(mut change) = body::classify(&accepted) else {
        pause(ctx, cursor, "a payload is not a valid change").await?;
        return Ok(Opened::Paused);
    };
    if header.signer != ctx.owner_key() && !matches!(&change, Change::Record(_)) {
        pause(ctx, cursor, "a member may publish only record changes").await?;
        return Ok(Opened::Paused);
    }
    if let Some(reason) = invalid_file_reason(data, &change) {
        pause(ctx, cursor, reason).await?;
        return Ok(Opened::Paused);
    }
    // An owner write that accepts a proposal names the proposer as the writer of
    // the record, as it does in the store of the owner device that signed it.
    if let Change::Record(record) = &mut change {
        if header.signer != ctx.owner_key() {
            record.mutation.writer = Some(header.signer.to_hex());
        } else if let Some(proposer) = proposer {
            record.mutation.writer = Some(proposer.to_hex());
        }
    }
    Ok(Opened::Change(change, retain_frame))
}

/// Open and apply a direct data entry.
pub(super) async fn apply_data(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    cursor: &mut Cursor,
    (header, data, proposer): (&EntryHeader, &DataBody, Option<NodeKey>),
    next: &ReplayStreamHead,
    (rows, earlier_paused): (&[LogRow], bool),
) -> Result<DataStep, ReadFailure> {
    let (mut change, retain_frame) =
        match open_direct_change(ctx, cursor, header, data, proposer).await? {
            Opened::Change(change, retain_frame) => (change, retain_frame),
            Opened::Paused => return Ok(DataStep::Stopped),
            Opened::NotUnderstood(kind) => return Ok(DataStep::NotUnderstood(kind)),
        };
    let retained = retain_frame.then(|| apply::retained_frame(header));
    match file::pre_fetch(ctx, header, &change, earlier_paused).await? {
        file::PreFetch::Proceed => {}
        file::PreFetch::Skip => {
            apply::at_head_retaining(ctx, &cursor.name, next, header, rows, retained.as_ref())
                .await?;
            return Ok(DataStep::Applied);
        }
        file::PreFetch::MissingSchema => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.seq,
                "deferring stream whose schema is not yet present locally"
            );
            return Ok(DataStep::Wait);
        }
    }
    let blob = match file::fetch(ctx, client, cursor, header, data, &mut change).await? {
        file::FetchedFile::Ready(blob) => blob,
        file::FetchedFile::InvalidEntry(reason) => {
            pause(ctx, cursor, reason).await?;
            return Ok(DataStep::Stopped);
        }
        file::FetchedFile::MissingBlob => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.seq,
                "deferring member stream whose record file is not yet available on the relay"
            );
            cursor.reader.stop();
            return Ok(DataStep::Deferred);
        }
    };
    let chunks = super::chunked_fetch::paths(ctx, &change);
    let outcome = apply::remote(
        ctx,
        apply::RemoteEntry {
            client,
            stream: &cursor.name,
            next,
            header,
            change,
            blob: blob.as_deref(),
            rows,
            earlier_paused,
            retained: retained.as_ref(),
        },
    )
    .await;
    if let Some(path) = &blob {
        let _ = disk::remove_private(path);
    }
    if matches!(
        &outcome,
        Ok(apply::ApplyOutcome::Applied | apply::ApplyOutcome::InvalidEntry(_))
    ) {
        for path in chunks {
            let _ = disk::remove_private(&path);
        }
    }
    match outcome? {
        apply::ApplyOutcome::Applied => Ok(DataStep::Applied),
        apply::ApplyOutcome::InvalidEntry(reason) => {
            pause(ctx, cursor, reason).await?;
            Ok(DataStep::Stopped)
        }
        apply::ApplyOutcome::MissingSchema => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.seq,
                "deferring stream whose schema is not yet present locally"
            );
            Ok(DataStep::Wait)
        }
    }
}
