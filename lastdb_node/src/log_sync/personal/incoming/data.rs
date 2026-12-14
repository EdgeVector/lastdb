//! A direct data entry in the receive path: open its sealed content, fetch its file, apply it.

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use mutation_log::{DataBody, EntryHeader, NodeKey, SealOpener};

use super::super::body::{self, Change};
use super::super::{apply, hold, Ctx};
use super::file::{self, invalid_file_reason};
use super::{freeze, Cursor};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// Outcome of opening and applying a direct data entry.
pub(super) enum DataStep {
    Applied,
    /// The stream was frozen.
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
    Change(Change),
    /// The content is damage, and the stream was frozen.
    Frozen,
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
        freeze(ctx, cursor, "a payload does not open").await?;
        return Ok(Opened::Frozen);
    };
    let Ok(accepted) = body::parse(&plain) else {
        freeze(ctx, cursor, "a payload is not an accepted write").await?;
        return Ok(Opened::Frozen);
    };
    if let Some(kind) = body::unknown_kind(&accepted) {
        return Ok(Opened::NotUnderstood(hold::named_kind(kind)));
    }
    let Ok(mut change) = body::classify(&accepted) else {
        freeze(ctx, cursor, "a payload is not a valid change").await?;
        return Ok(Opened::Frozen);
    };
    if header.node_key != ctx.owner_key() && !matches!(&change, Change::Record(_)) {
        freeze(ctx, cursor, "a member may publish only record changes").await?;
        return Ok(Opened::Frozen);
    }
    if let Some(reason) = invalid_file_reason(data, &change) {
        freeze(ctx, cursor, reason).await?;
        return Ok(Opened::Frozen);
    }
    // An owner write that accepts a proposal names the proposer as the writer of
    // the record, as it does in the store of the owner device that signed it.
    if let Change::Record(record) = &mut change {
        if header.node_key != ctx.owner_key() {
            record.mutation.writer = Some(header.node_key.to_hex());
        } else if let Some(proposer) = proposer {
            record.mutation.writer = Some(proposer.to_hex());
        }
    }
    Ok(Opened::Change(change))
}

/// Open and apply a direct data entry.
pub(super) async fn apply_data(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    (header, data, proposer): (&EntryHeader, &DataBody, Option<NodeKey>),
    next: &ReplayStreamHead,
    (rows, earlier_paused): (&[LogRow], bool),
) -> Result<DataStep, String> {
    let change = match open_direct_change(ctx, cursor, header, data, proposer).await? {
        Opened::Change(change) => change,
        Opened::Frozen => return Ok(DataStep::Stopped),
        Opened::NotUnderstood(kind) => return Ok(DataStep::NotUnderstood(kind)),
    };
    match file::pre_fetch(ctx, header, &change, earlier_paused).await? {
        file::PreFetch::Proceed => {}
        file::PreFetch::Skip => {
            apply::at_head(ctx, &cursor.name, next, header, rows).await?;
            return Ok(DataStep::Applied);
        }
        file::PreFetch::MissingSchema => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.writer_seq,
                "deferring stream whose schema is not yet present locally"
            );
            return Ok(DataStep::Wait);
        }
    }
    let blob = match file::fetch(ctx, client, cursor, header, data, &change).await? {
        file::FetchedFile::Ready(blob) => blob,
        file::FetchedFile::InvalidEntry(reason) => {
            return freeze(ctx, cursor, reason)
                .await
                .map(|()| DataStep::Stopped);
        }
        file::FetchedFile::MissingBlob => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.writer_seq,
                "deferring member stream whose record file is not yet available on the relay"
            );
            cursor.reader.stop();
            return Ok(DataStep::Deferred);
        }
    };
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
        },
    )
    .await;
    if let Some(path) = &blob {
        let _ = disk::remove_private(path);
    }
    match outcome? {
        apply::ApplyOutcome::Applied => Ok(DataStep::Applied),
        apply::ApplyOutcome::InvalidEntry(reason) => freeze(ctx, cursor, reason)
            .await
            .map(|()| DataStep::Stopped),
        apply::ApplyOutcome::MissingSchema => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                stream = %cursor.name,
                seq = header.writer_seq,
                "deferring stream whose schema is not yet present locally"
            );
            Ok(DataStep::Wait)
        }
    }
}
