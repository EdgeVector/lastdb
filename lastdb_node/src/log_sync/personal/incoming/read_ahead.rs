//! Read the next page of a stream while the entries of the page before it are applied.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;

use futures::future::poll_fn;
use futures::FutureExt;

use super::super::Ctx;
use super::check_ahead::{check_files, named_files, Checked};
use super::Cursor;
use crate::log_sync::relay::{LogReadError, Page, RelayClient};

type Read = Result<(Page, Checked), LogReadError>;

enum Slot<'a> {
    Empty,
    Reading(Pin<Box<dyn Future<Output = Read> + Send + 'a>>),
    Ready(Read),
}

/// The next page of each cursor, by its index. One page of a stream is read ahead, so memory
/// does not depend on the length of the stream.
pub(super) struct ReadAhead<'a> {
    ctx: &'a Ctx<'a>,
    client: &'a RelayClient,
    slots: Vec<Slot<'a>>,
}

impl<'a> ReadAhead<'a> {
    pub(super) fn new(ctx: &'a Ctx<'a>, client: &'a RelayClient, streams: usize) -> Self {
        Self {
            ctx,
            client,
            slots: (0..streams).map(|_| Slot::Empty).collect(),
        }
    }

    /// Start the read of the page after the one `cursor` holds, or move a started read on.
    /// Returns at once. At most `limit` streams read ahead together.
    pub(super) async fn advance(&mut self, index: usize, cursor: &Cursor, limit: usize) {
        if matches!(self.slots[index], Slot::Empty) && self.reading() < limit {
            self.slots[index] = self.start(cursor);
        }
        poll_fn(|context| {
            for slot in &mut self.slots {
                if let Slot::Reading(read) = slot {
                    if let Poll::Ready(read) = read.as_mut().poll(context) {
                        *slot = Slot::Ready(read);
                    }
                }
            }
            Poll::Ready(())
        })
        .await;
    }

    /// Give each cursor that needs a page the one read ahead for it. A read that failed is
    /// dropped: the cursor reads the page itself and decides on the error of that read.
    pub(super) async fn hand_over(&mut self, cursors: &mut [Cursor]) {
        for (index, cursor) in cursors.iter_mut().enumerate() {
            if cursor.reader.next_seq().is_none() {
                self.slots[index] = Slot::Empty;
            }
            if !cursor.reader.needs_page() {
                continue;
            }
            let read = match std::mem::replace(&mut self.slots[index], Slot::Empty) {
                Slot::Empty => continue,
                Slot::Reading(read) => read.await,
                Slot::Ready(read) => read,
            };
            if let Ok((page, checked)) = read {
                cursor.reader.give(page);
                cursor.checked = checked;
            }
        }
    }

    fn reading(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| !matches!(slot, Slot::Empty))
            .count()
    }

    fn start(&self, cursor: &Cursor) -> Slot<'a> {
        let (ctx, client) = (self.ctx, self.client);
        let Some(request) = cursor.reader.next_page() else {
            return Slot::Empty;
        };
        let read = async move {
            let page = request.read(&ctx.database_id, client).await?;
            let files = named_files(ctx, client, page.entries.iter().map(|item| &item.entry));
            let checked = check_files(ctx, client, files).await;
            Ok((page, checked))
        };
        Slot::Reading(read.boxed())
    }
}
