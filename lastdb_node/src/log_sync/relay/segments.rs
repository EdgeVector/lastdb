//! Log segments on the relay (`docs/designs/relay-protocol.md`, "Log segments"): the append of
//! one, and a `log.read` whose segments are fetched and opened in place.

use mutation_log::SignedEntry;
use relay_protocol::{
    decode_segment, LogAppend, LogAppendRequest, LogRead, LogReadAnswer, LogReadRequest, ReadItem,
    SegmentAppend, SegmentRef, MAX_SEGMENT_BYTES,
};

use futures::{FutureExt, StreamExt, TryStreamExt};

use super::{append_counts, RelayClient, BEHIND_THE_TRIM};

/// Segments of one page fetched at once. Each fetch opens a fresh connection to the store, so a
/// page of one-entry segments fetched one after another costs a round trip and a handshake per
/// entry; a sweep that reads the entries after an old snapshot reads thousands of them.
const SEGMENT_FETCHES: usize = 8;

/// One entry returned by [`RelayClient::read_page`].
pub(in crate::log_sync) struct ReadEntry {
    pub(in crate::log_sync) entry: SignedEntry,
    /// Stored JSON byte length when returned inline; `0` when unpacked from a segment blob.
    pub(in crate::log_sync) inline_bytes: u64,
}

/// One page of a `log.read`.
pub(in crate::log_sync) struct Page {
    /// The entries in stream order, those of a segment in its place.
    pub(in crate::log_sync) entries: Vec<ReadEntry>,
    pub(in crate::log_sync) cursor: Option<String>,
    /// The digests of the segment blobs that held entries of this page.
    pub(in crate::log_sync) segments: Vec<String>,
}

impl RelayClient {
    /// Append a log segment of `entries`, consecutive entries of this node's stream, whose bytes
    /// the caller put on the relay as the blob the segment names. Answers `(stored, duplicate)`
    /// in entries, like [`Self::append`].
    pub(in crate::log_sync) async fn append_segment(
        &self,
        database_id: &str,
        segment: &SegmentAppend,
        entries: &[&SignedEntry],
    ) -> Result<(u64, u64), String> {
        let request = LogAppendRequest::segment(database_id.to_owned(), segment.clone());
        let answer = self.call::<LogAppend>(&request).await?;
        let (stored, duplicate) = append_counts(answer, entries.len() as u64);
        if let Some(usage) = &self.usage {
            usage.entries_accepted(database_id, entries, stored.saturating_add(duplicate), true)?;
        }
        Ok((stored, duplicate))
    }

    /// Count `entries`, which the relay holds already in a segment, in the usage ledger. An entry
    /// the ledger counted already is skipped, so a repeat changes nothing.
    pub(in crate::log_sync) fn segment_entries_held(
        &self,
        database_id: &str,
        entries: &[&SignedEntry],
    ) -> Result<(), String> {
        match &self.usage {
            Some(usage) => usage.entries_accepted(database_id, entries, entries.len() as u64, true),
            None => Ok(()),
        }
    }

    /// [`Self::read`], with the digests of the log segments that held the entries. A segment
    /// is fetched and opened here, so a caller sees the entries it holds as if they were stored
    /// one by one. On a read of one device from `from_seq`, the entries of the first segment
    /// below `from_seq` are left out.
    pub(in crate::log_sync) async fn read_page(
        &self,
        database_id: &str,
        signer: &str,
        stream: Option<&str>,
        from_seq: u64,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<Page, String> {
        let request = read_request(database_id, signer, stream, from_seq, cursor, limit);
        let LogReadAnswer {
            entries: items,
            cursor: next,
        } = self
            .call_tracked::<LogRead>(&request)
            .await
            .map(|(answer, _)| answer)
            .map_err(|error| {
                if error.status == Some(410) {
                    format!("{BEHIND_THE_TRIM}: {}", error.message)
                } else {
                    error.message
                }
            })?;
        let skip_below = stream.is_some().then_some(from_seq);
        // The segments of the page are fetched a few at a time, and opened in their place.
        // The futures are made and boxed before the stream, so that no closure is part of its
        // type: a closure there fails the `Send` check of the spawned sync turn for every
        // lifetime.
        let fetches: Vec<_> = items
            .iter()
            .map(|item| self.open_item(item).boxed())
            .collect();
        let opened: Vec<Option<relay_protocol::SegmentEntries>> = futures::stream::iter(fetches)
            .buffered(SEGMENT_FETCHES)
            .try_collect()
            .await?;
        let mut page = Page {
            entries: Vec::with_capacity(items.len()),
            cursor: next,
            segments: Vec::new(),
        };
        for (index, (item, opened)) in items.into_iter().zip(opened).enumerate() {
            match item {
                ReadItem::Entry { entry } => {
                    let inline_bytes = entry.frame().len() as u64;
                    page.entries.push(ReadEntry {
                        entry: *entry,
                        inline_bytes,
                    });
                }
                ReadItem::Segment { segment } => {
                    let Some(opened) = opened else {
                        continue;
                    };
                    let from = if index == 0 {
                        skip_below.unwrap_or(0)
                    } else {
                        0
                    };
                    for entry in opened.entries {
                        if entry.header().seq >= from {
                            page.entries.push(ReadEntry {
                                entry,
                                inline_bytes: 0,
                            });
                        }
                    }
                    page.segments.push(segment.blob_id);
                    // A frame of a format this build does not know: the stream waits there, as
                    // at an item of an unknown kind.
                    if let Some(format) = opened.stopped_at_format {
                        tracing::warn!(
                            target: "lastdbd::log_sync",
                            format,
                            "a log segment holds a frame of a format this LastDB does not \
                             understand; its stream waits there until an upgrade"
                        );
                        page.cursor = None;
                        break;
                    }
                }
                // An item of a kind this build does not know: the page ends before it and has
                // no next page, so the stream reads as ending there. The next turn asks again
                // from the same place, and a build that knows the kind reads on.
                ReadItem::Unknown => {
                    page.cursor = None;
                    break;
                }
            }
        }
        Ok(page)
    }

    /// The entries of `item` when it is a segment, fetched and opened; `None` for an entry.
    async fn open_item(
        &self,
        item: &ReadItem,
    ) -> Result<Option<relay_protocol::SegmentEntries>, String> {
        match item {
            ReadItem::Segment { segment } => self.open_segment(segment).await.map(Some),
            ReadItem::Entry { .. } | ReadItem::Unknown => Ok(None),
        }
    }

    /// The entries of a log segment, after a check that the blob holds exactly the entries the
    /// relay named: that stream, `first_seq` through `last_seq` in order, the last with id
    /// `last_entry_id`. The signatures and the chain are the caller's to check, as for any entry.
    /// An entry of a label this build does not know is an entry like the others here: the
    /// reader of the stream keeps it and waits at it.
    async fn open_segment(
        &self,
        segment: &SegmentRef,
    ) -> Result<relay_protocol::SegmentEntries, String> {
        let bad = |what: &str| format!("log segment {}: {what}", segment.blob_id);
        if segment.bytes == 0 || segment.bytes > MAX_SEGMENT_BYTES {
            return Err(bad("has an unusable length"));
        }
        if segment.last_seq < segment.first_seq {
            return Err(bad("not a list of entries"));
        }
        let bytes = self
            .fetch_bytes(
                &segment.url,
                &segment.headers,
                &segment.blob_id,
                segment.bytes,
            )
            .await?;
        decode_segment(segment, &bytes)
    }
}

/// The `log.read` request of one page: the next page of `cursor`, or the first page of
/// `signer` (and `stream`) from `from_seq`.
fn read_request(
    database_id: &str,
    signer: &str,
    stream: Option<&str>,
    from_seq: u64,
    cursor: Option<&str>,
    limit: u32,
) -> LogReadRequest {
    match cursor {
        Some(cursor) => LogReadRequest {
            database_id: database_id.to_owned(),
            cursor: Some(cursor.to_owned()),
            limit: Some(limit),
            ..LogReadRequest::default()
        },
        None => LogReadRequest {
            database_id: database_id.to_owned(),
            signer: Some(signer.to_owned()),
            stream: stream.map(str::to_owned),
            from_seq: Some(from_seq),
            cursor: None,
            limit: Some(limit),
        },
    }
}
