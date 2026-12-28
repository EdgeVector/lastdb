//! Fetch the next files of one writer while the files before them are applied.
//!
//! The name of a file is its number, so no request needs the answer to another. The number of
//! requests on the way starts at one and grows with each file found: a live device that finds
//! nothing new sends one request, and a device that is far behind soon has many on the way.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::{Context, Poll};

use cloud_log_storage::{BundleCursor, BundleIndex, ObjectKey};
use futures::future::BoxFuture;
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt};

use super::Source;
use crate::log_sync::direct_r2::read::OpenedFile;

/// The most files of one writer asked for at once.
const FILES: usize = 64;
/// The most bytes they may take, by the size of the largest file found so far.
const BYTES: usize = 32 * 1024 * 1024;

type Answer = Result<Option<OpenedFile>, String>;

pub(super) struct Ahead<'a> {
    source: Source<'a>,
    generation: &'a str,
    at: BundleCursor,
    next: Option<BundleIndex>,
    running: FuturesOrdered<BoxFuture<'a, Answer>>,
    ready: VecDeque<Answer>,
    window: usize,
    largest: usize,
}

impl<'a> Ahead<'a> {
    pub(super) fn new(source: Source<'a>, generation: &'a str, at: BundleCursor) -> Self {
        Self {
            source,
            generation,
            at,
            next: Some(at.next_bundle_index),
            running: FuturesOrdered::new(),
            ready: VecDeque::new(),
            window: 1,
            largest: 1,
        }
    }

    /// The next file. `None` when the writer has no further one.
    pub(super) async fn next(&mut self) -> Answer {
        let answer = poll_fn(|context| {
            self.poll(context);
            self.ready.pop_front().map_or(Poll::Pending, Poll::Ready)
        })
        .await;
        self.found(answer)
    }

    /// The next file, when it has arrived already.
    pub(super) fn arrived(&mut self) -> Option<OpenedFile> {
        if !matches!(self.ready.front(), Some(Ok(Some(_)))) {
            return None;
        }
        let answer = self.ready.pop_front()?;
        self.found(answer).ok().flatten()
    }

    /// Do `work`, and move the requests on meanwhile.
    pub(super) async fn beside<W: Future>(&mut self, work: W) -> W::Output {
        let mut work = pin!(work);
        poll_fn(|context| {
            self.poll(context);
            work.as_mut().poll(context)
        })
        .await
    }

    fn found(&mut self, answer: Answer) -> Answer {
        if let Ok(Some(file)) = &answer {
            self.largest = self.largest.max(file.bytes.len());
            self.window = (self.window + 1).min((BYTES / self.largest).clamp(1, FILES));
        }
        answer
    }

    fn poll(&mut self, context: &mut Context<'_>) {
        loop {
            while self.running.len() + self.ready.len() < self.window {
                let Some(index) = self.next else { break };
                self.next = index.checked_next();
                self.running.push_back(self.fetch(index));
            }
            let Poll::Ready(Some(answer)) = self.running.poll_next_unpin(context) else {
                return;
            };
            if !matches!(answer, Ok(Some(_))) {
                // Nothing after a missing or failed file can be applied.
                self.next = None;
                self.running.clear();
            }
            self.ready.push_back(answer);
        }
    }

    fn fetch(&self, index: BundleIndex) -> BoxFuture<'a, Answer> {
        let object = ObjectKey::bundle(
            self.source.locator,
            &self.at.database.to_hex(),
            self.generation,
            &self.at.stream.to_hex(),
            index,
        );
        let Source { read, key, .. } = self.source;
        async move { read.open_file(&object?, key).await }.boxed()
    }
}
