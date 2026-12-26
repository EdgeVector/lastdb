//! Read the next pages of a stream while the entries of the page before them are applied.

use std::pin::Pin;
use std::task::Poll;

use futures::future::poll_fn;
use futures::{FutureExt, Stream, StreamExt};

use super::super::Ctx;
use super::check_ahead::{check_files, named_files, Checked};
use super::Cursor;
use crate::log_sync::relay::{LogReadError, Page, RelayClient};
use crate::log_sync::stream_reader::PageRequest;

/// Pages of one stream whose segments are fetched at once. The relay's answer names the page
/// after it, so that page is asked for before the segments of this one are here.
const PAGES_AHEAD: usize = 2;

struct Read {
    request: PageRequest,
    page: Page,
    /// The files of the page that the relay holds.
    checked: Checked,
}

type Pages<'a> = Pin<Box<dyn Stream<Item = Result<Read, LogReadError>> + Send + 'a>>;

/// The pages of one stream that were asked for ahead, and the first of them once it is here.
struct Ahead<'a> {
    pages: Pages<'a>,
    first: Option<Result<Read, LogReadError>>,
}

/// The pages read ahead for each cursor, by its index. Their number is bounded, so memory does
/// not depend on the length of a stream.
pub(super) struct ReadAhead<'a> {
    ctx: &'a Ctx<'a>,
    client: &'a RelayClient,
    streams: Vec<Option<Ahead<'a>>>,
}

impl<'a> ReadAhead<'a> {
    pub(super) fn new(ctx: &'a Ctx<'a>, client: &'a RelayClient, streams: usize) -> Self {
        Self {
            ctx,
            client,
            streams: (0..streams).map(|_| None).collect(),
        }
    }

    /// Start to read the pages after the one `cursor` holds, and move every started read on.
    /// Returns at once. At most `limit` streams read ahead together.
    pub(super) async fn advance(&mut self, index: usize, cursor: &Cursor, limit: usize) {
        if self.streams[index].is_none() && self.streams.iter().flatten().count() < limit {
            self.streams[index] = cursor.reader.next_page().map(|request| Ahead {
                pages: pages(self.ctx, self.client, request),
                first: None,
            });
        }
        poll_fn(|context| {
            for ahead in self.streams.iter_mut().flatten() {
                if ahead.first.is_none() {
                    if let Poll::Ready(read) = ahead.pages.as_mut().poll_next(context) {
                        ahead.first = read;
                    }
                }
            }
            Poll::Ready(())
        })
        .await;
    }

    /// Give each cursor that needs a page the one read ahead for it. After a read that failed, or
    /// one that is not of the page due, the cursor reads the page itself and decides on the
    /// error of that read.
    pub(super) async fn hand_over(&mut self, cursors: &mut [Cursor]) {
        for (index, cursor) in cursors.iter_mut().enumerate() {
            if cursor.reader.next_seq().is_none() {
                self.streams[index] = None;
            }
            if !cursor.reader.needs_page() {
                continue;
            }
            let Some(ahead) = &mut self.streams[index] else {
                continue;
            };
            let read = match ahead.first.take() {
                Some(read) => Some(read),
                None => ahead.pages.next().await,
            };
            let mut given = false;
            if let Some(Ok(read)) = read {
                given = cursor.reader.give(&read.request, read.page);
                if given {
                    cursor.checked = read.checked;
                }
            }
            if !given {
                self.streams[index] = None;
            }
        }
    }
}

/// The page of `first` and the pages after it, in order.
fn pages<'a>(ctx: &'a Ctx<'a>, client: &'a RelayClient, first: PageRequest) -> Pages<'a> {
    let opened = futures::stream::unfold(Some(first), move |request| {
        list(ctx, client, request).boxed()
    });
    opened.buffered(PAGES_AHEAD).boxed()
}

type Opening<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<Read, LogReadError>> + Send + 'a>>;

/// List one page. Returns the read that opens it, and the request of the page after it.
async fn list<'a>(
    ctx: &'a Ctx<'a>,
    client: &'a RelayClient,
    request: Option<PageRequest>,
) -> Option<(Opening<'a>, Option<PageRequest>)> {
    let request = request?;
    match request.list(&ctx.database_id, client).await {
        Ok(answer) => {
            let after = request.after(&answer);
            let open = async move {
                let page = request.open(answer, client).await?;
                let files = named_files(ctx, client, page.entries.iter().map(|item| &item.entry));
                let checked = check_files(ctx, client, files).await;
                Ok(Read {
                    request,
                    page,
                    checked,
                })
            };
            Some((open.boxed(), after))
        }
        Err(error) => Some((async move { Err(error) }.boxed(), None)),
    }
}
