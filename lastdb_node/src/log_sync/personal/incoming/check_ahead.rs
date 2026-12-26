//! Ask the relay about the files of a page of entries together, before they are applied.

use std::collections::HashSet;

use futures::{FutureExt, StreamExt};
use mutation_log::{SealOpener, SignedEntry, StreamKind};

use super::super::body::{self, Change, RecordFile};
use super::super::{files, Ctx};
use super::file::invalid_file_reason;
use super::Cursor;
use crate::log_sync::relay::RelayClient;

/// The files, by digest and sealed length, that the relay said it holds.
pub(super) type Checked = HashSet<(String, u64)>;

/// Files asked for at once by [`check_ahead`].
const CHECKS: usize = 16;

/// Ask the relay about the files of `entry` and of the entries read after it together, so that
/// [`super::file::fetch`] does not wait for one answer after another. Only a file the relay holds
/// with the length of its entry is kept. Any other answer is dropped, and `fetch` asks again and
/// decides at the entry itself. Nothing is applied here, and the entry is verified as always.
pub(super) async fn check_ahead(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    entry: &SignedEntry,
) {
    if !client.uses_named_files() {
        return;
    }
    let Some(first) = named_file(ctx, entry) else {
        return;
    };
    if cursor.checked.contains(&first) {
        return;
    }
    let mut ahead = Checked::from([first]);
    ahead.extend(
        cursor
            .reader
            .peek_batch(relay_protocol::MAX_BATCH, |_| true)
            .iter()
            .filter_map(|entry| named_file(ctx, entry)),
    );
    // Made and boxed before the stream: see `RelayClient::read_page`.
    let asks: Vec<_> = ahead
        .into_iter()
        .map(|file| check_one(client, &ctx.database_id, file).boxed())
        .collect();
    let answers: Vec<Option<(String, u64)>> = futures::stream::iter(asks)
        .buffer_unordered(CHECKS)
        .collect()
        .await;
    cursor.checked = answers.into_iter().flatten().collect();
}

async fn check_one(
    client: &RelayClient,
    database_id: &str,
    file: (String, u64),
) -> Option<(String, u64)> {
    client
        .check_attachment(database_id, &file.0, file.1)
        .await
        .is_ok()
        .then_some(file)
}

/// The single file a direct record write sets, by digest and sealed length.
fn named_file(ctx: &Ctx<'_>, entry: &SignedEntry) -> Option<(String, u64)> {
    let SignedEntry::Data { header, body, .. } = entry else {
        return None;
    };
    let file = body.file.as_ref()?;
    if body.stream != StreamKind::Direct {
        return None;
    }
    let plain = ctx.sealer.open(header, &body.payload)?;
    let accepted = body::parse(&plain).ok()?;
    let change = body::classify(&accepted).ok()?;
    if invalid_file_reason(body, &change).is_some() {
        return None;
    }
    let Change::Record(record) = change else {
        return None;
    };
    let RecordFile::Put(marker) = &record.file else {
        return None;
    };
    record
        .chunks
        .is_none()
        .then(|| (file.to_hex(), marker.size_bytes + files::ENVELOPE_OVERHEAD))
}
