//! Read the next pages of a stream while the entries of the page before them are applied.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::{pin, Pin};
use std::task::{Context, Poll};

use futures::future::poll_fn;
use futures::{FutureExt, Stream, StreamExt};

use super::super::Ctx;
use super::check_ahead::{check_files, named_files, Checked};
use super::Cursor;
use crate::log_sync::relay::{LogReadError, Page, RelayClient};
use crate::log_sync::stream_reader::{PageRequest, StreamReader};

/// Pages of one stream whose segments are fetched at once. The relay's answer names the page
/// after it, so that page is asked for before the segments of this one are here.
const PAGES_AHEAD: usize = 2;

/// The same for ranges, whose segments are small: enough pages that the download slots of the
/// process stay in use while the last segments of the first page arrive.
const RANGES_AHEAD: usize = 4;

/// Pages of one stream that are here and wait for their turn to be applied. The read of a stream
/// goes on until it has this many, so memory does not depend on the length of a stream.
const PAGES_READY: usize = 4;

/// Pages of one stream listed at once when no list needs the answer to another
/// ([`StreamReader::ranges`]). A list is one round trip and holds no entries of a segment, so
/// more of them can wait than pages with their segments.
const LISTS_AHEAD: usize = crate::log_sync::relay::CALLS_AT_ONCE;

struct Read {
    request: PageRequest,
    page: Page,
    /// The files of the page that the relay holds.
    checked: Checked,
}

type Pages<'a> = Pin<Box<dyn Stream<Item = Result<Read, LogReadError>> + Send + 'a>>;

/// The pages of one stream that were asked for ahead, and those of them that are here.
struct Ahead<'a> {
    pages: Pages<'a>,
    ready: VecDeque<Result<Read, LogReadError>>,
    /// No page follows those in `ready`.
    ended: bool,
    /// The pages are ranges of positions ([`StreamReader::ranges`]).
    ranges: bool,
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

    /// Start to read the pages after the one `cursor` holds. At most `limit` streams read ahead
    /// together. The read goes on in [`Self::beside`].
    pub(super) fn start(&mut self, index: usize, cursor: &Cursor, limit: usize) {
        // Items that hold many entries follow small ones: the cursor reads them in fewer pages.
        if self.streams[index]
            .as_ref()
            .is_some_and(|ahead| ahead.ranges && cursor.reader.ranges().is_none())
        {
            self.streams[index] = None;
        }
        if self.streams[index].is_none() && self.streams.iter().flatten().count() < limit {
            self.streams[index] = read_ahead(self.ctx, self.client, &cursor.reader);
        }
    }

    /// Do `work`, and move every started read on meanwhile: a page arrives while the page before
    /// it is applied.
    pub(super) async fn beside<W: Future>(&mut self, work: W) -> W::Output {
        let mut work = pin!(work);
        poll_fn(|context| {
            self.poll(context);
            work.as_mut().poll(context)
        })
        .await
    }

    fn poll(&mut self, context: &mut Context<'_>) {
        for ahead in self.streams.iter_mut().flatten() {
            while !ahead.ended && ahead.ready.len() < PAGES_READY {
                match ahead.pages.as_mut().poll_next(context) {
                    Poll::Ready(Some(read)) => ahead.ready.push_back(read),
                    Poll::Ready(None) => ahead.ended = true,
                    Poll::Pending => break,
                }
            }
        }
    }

    /// The next page read ahead for the cursor `index`. `None` when none was asked for.
    async fn next(&mut self, index: usize) -> Option<Result<Read, LogReadError>> {
        poll_fn(|context| {
            self.poll(context);
            match &mut self.streams[index] {
                Some(ahead) => match ahead.ready.pop_front() {
                    None if !ahead.ended => Poll::Pending,
                    read => Poll::Ready(read),
                },
                None => Poll::Ready(None),
            }
        })
        .await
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
            if self.streams[index].is_none() {
                continue;
            }
            let mut given = false;
            if let Some(Ok(read)) = self.next(index).await {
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

/// Start to read the page that `reader` needs next and the pages after it, in order.
fn read_ahead<'a>(
    ctx: &'a Ctx<'a>,
    client: &'a RelayClient,
    reader: &StreamReader,
) -> Option<Ahead<'a>> {
    let (pages, ranges): (Pages<'a>, bool) = if let Some(ranges) = reader.ranges() {
        let lists = ranges.map(move |request| list(ctx, client, Some(request)).boxed());
        let opened = futures::stream::iter(lists)
            .buffered(LISTS_AHEAD)
            .filter_map(|listed| std::future::ready(listed.map(|(open, _)| open)));
        (opened.buffered(RANGES_AHEAD).boxed(), true)
    } else {
        let opened = futures::stream::unfold(Some(reader.next_page()?), move |request| {
            list(ctx, client, request).boxed()
        });
        (opened.buffered(PAGES_AHEAD).boxed(), false)
    };
    Some(Ahead {
        pages,
        ready: VecDeque::new(),
        ended: false,
        ranges,
    })
}

type Opening<'a> = Pin<Box<dyn Future<Output = Result<Read, LogReadError>> + Send + 'a>>;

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
