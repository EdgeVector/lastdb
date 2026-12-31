//! Fetch the next files of one writer while the files before them are applied.
//!
//! The name of a file is its number, so no request needs the answer to another. The number of
//! requests on the way starts at one and grows with each file found: a live device that finds
//! nothing new sends one request, and a device that is far behind soon has many on the way.
//!
//! The end file of the writer says how far to read, so a device that holds everything asks for
//! no log file. A writer without one is read to the first miss. While it is not known whether
//! there is one, both are asked for at once.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::{Context, Poll};

use cloud_log_storage::{BundleCursor, BundleIndex, ObjectKey, StreamEnd, FIRST_BUNDLE_INDEX};
use futures::future::{join, ready, BoxFuture};
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt};

use super::attachments::Attachments;
use super::stretch::Stretch;
use super::Source;
use crate::log_sync::direct_r2::read::{LogFile, OpenedFile};

/// The most files of one writer asked for at once.
const FILES: usize = 64;
/// The most bytes they may take. Each request has a size limit, and the limits together stay
/// within this.
const BYTES: usize = 32 * 1024 * 1024;
/// How many writers are looked at together. What their looks bring stays within [`BYTES`].
pub(super) const WRITERS: usize = 64;
/// The largest log file.
const LARGEST: usize = relay_protocol::MAX_SEGMENT_BYTES as usize;

type Answer = Result<Option<OpenedFile>, String>;
/// The file asked for, the size limit of the request, and the answer.
type Asked = (BundleIndex, usize, Result<LogFile, String>);

/// Where the log of a writer is, as far as one look tells.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    /// Its end file is here.
    Here,
    /// Its end file says that the log goes on elsewhere.
    Moved,
    /// This node read files of the writer here, and saw no end file.
    Unknown,
    /// The writer has sent nothing here that this node read.
    Unused,
}

pub(super) struct Ahead<'a> {
    source: Source<'a>,
    attachments: &'a Attachments<'a>,
    generation: &'a str,
    at: BundleCursor,
    next: Option<BundleIndex>,
    /// The last file the end file names.
    last: Option<BundleIndex>,
    end: Option<StreamEnd>,
    /// The request for the end file was answered.
    end_known: bool,
    running: FuturesOrdered<BoxFuture<'a, Asked>>,
    ready: VecDeque<Answer>,
    /// How many files may be on the way or waiting.
    window: usize,
    /// The size limit of the next request. Only a request that is alone may bring a file of any
    /// size.
    limit: usize,
    /// The largest file so far.
    largest: usize,
    /// Other writers look too: a file over the limit is left for this writer's turn.
    looking: bool,
}

impl<'a> Ahead<'a> {
    pub(super) fn new(
        source: Source<'a>,
        attachments: &'a Attachments<'a>,
        generation: &'a str,
        at: BundleCursor,
    ) -> Self {
        Self {
            source,
            attachments,
            generation,
            at,
            next: Some(at.next_bundle_index),
            last: None,
            end: None,
            end_known: false,
            running: FuturesOrdered::new(),
            ready: VecDeque::new(),
            window: 1,
            limit: BYTES / WRITERS,
            largest: 0,
            looking: false,
        }
    }

    /// Where the first file asked for starts.
    pub(super) const fn start(&self) -> BundleCursor {
        self.at
    }

    /// Whether the writer has an end file. `None` when it was not asked for, or did not answer.
    pub(super) fn has_end(&self) -> Option<bool> {
        self.end_known.then_some(self.end.is_some())
    }

    /// What the look says about the place of the log.
    pub(super) fn place(&self) -> Place {
        match self.end {
            Some(end) if end.moved => Place::Moved,
            Some(_) => Place::Here,
            // A writer that sent nothing yet has no end file either.
            None if self.at.next_bundle_index == FIRST_BUNDLE_INDEX => Place::Unused,
            None => Place::Unknown,
        }
    }

    /// Ask for the end file.
    fn ask_end(&self) -> BoxFuture<'a, Result<Option<StreamEnd>, String>> {
        let object = self.object(self.at.next_bundle_index);
        let read = self.source.read;
        async move { read.stream_end(&object?).await }.boxed()
    }

    /// Keep the answer about the end file. False when there was none.
    fn keep_end(&mut self, end: Result<Option<StreamEnd>, String>) -> bool {
        match end {
            Ok(end) => {
                self.last = end.map(|end| end.last_bundle_index);
                self.end = end;
                self.end_known = true;
                true
            }
            Err(error) => {
                self.next = None;
                self.ready.clear();
                self.ready.push_back(Err(error));
                false
            }
        }
    }

    /// Ask whether there is a further file, and wait for the answers. The file is kept for
    /// [`Self::next`]. Nothing is on the way afterwards, so no request waits while other writers
    /// have their turn.
    ///
    /// `has_end` is what an earlier look learned. A writer gets its end file with its next log
    /// file, so for one without it the log file is enough.
    pub(super) async fn look(&mut self, has_end: Option<bool>) {
        match has_end {
            Some(true) => {
                let end = self.ask_end().await;
                if self.keep_end(end) {
                    self.first_file().await;
                }
            }
            Some(false) => self.first_file().await,
            None => {
                let end = self.ask_end();
                let (end, ()) = join(end, self.first_file()).await;
                self.keep_end(end);
            }
        }
    }

    /// Ask for the first file, unless the end file rules it out.
    async fn first_file(&mut self) {
        self.looking = true;
        poll_fn(|context| {
            self.poll(context);
            if self.running.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        self.looking = false;
    }

    /// Whether the look found a file, or one too large for a look.
    pub(super) fn found_more(&self) -> bool {
        self.next.is_some() || matches!(self.ready.front(), Some(Ok(Some(_))))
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

    /// The next file while `stretch` goes on. After it, only the files that have arrived: they are
    /// downloaded and checked, and the next read of this writer would do both again.
    pub(super) async fn next_in(&mut self, stretch: &mut Stretch<'_>) -> Answer {
        if stretch.goes_on().await {
            return self.next().await;
        }
        self.next = None;
        self.running.clear();
        Ok(self.arrived())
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
            // With a known end there is no miss to run into.
            self.window = self.last.map_or(self.window + 1, |_| FILES);
            self.make_room(file.bytes.len());
        }
        answer
    }

    /// Expect files of `size` bytes: allow each request somewhat more, and send fewer of them.
    fn make_room(&mut self, size: usize) {
        self.largest = self.largest.max(size);
        self.limit = self
            .largest
            .next_power_of_two()
            .clamp(BYTES / FILES, LARGEST);
        self.window = self.window.min(BYTES / self.limit);
    }

    fn poll(&mut self, context: &mut Context<'_>) {
        loop {
            while self.running.len() + self.ready.len() < self.window {
                let Some(index) = self.next else { break };
                self.next = index.checked_next();
                self.running.push_back(self.fetch(index));
            }
            let Poll::Ready(Some((index, limit, answer))) = self.running.poll_next_unpin(context)
            else {
                return;
            };
            let answer = match answer {
                Ok(LogFile::Found(file)) => {
                    self.ready.push_back(Ok(Some(file)));
                    continue;
                }
                Ok(LogFile::Larger) if self.looking => {
                    // Too large to hold beside the files of other writers. Ask again alone.
                    self.next = Some(index);
                    self.limit = LARGEST;
                    return;
                }
                Ok(LogFile::Larger) if limit < LARGEST => {
                    // Ask again from this file on, with a higher limit.
                    self.running.clear();
                    self.next = Some(index);
                    self.make_room(limit + 1);
                    continue;
                }
                Ok(LogFile::Larger) => Err("direct R2 log file exceeds its size limit".into()),
                Ok(LogFile::Missing) => Ok(None),
                Err(error) => Err(error),
            };
            // Nothing after a missing or failed file can be applied.
            self.next = None;
            self.running.clear();
            self.ready.push_back(answer);
        }
    }

    fn object(&self, index: BundleIndex) -> Result<ObjectKey, String> {
        crate::log_sync::direct_r2::paths::bundle_key(
            self.source.locator,
            &self.at.database.to_hex(),
            self.generation,
            &self.at.stream.to_hex(),
            index,
            self.source.prefix,
        )
    }

    fn fetch(&self, index: BundleIndex) -> BoxFuture<'a, Asked> {
        let limit = self.limit;
        if self.last.is_some_and(|last| index.get() > last.get()) {
            return ready((index, limit, Ok(LogFile::Missing))).boxed();
        }
        let object = self.object(index);
        let Source { read, key, .. } = self.source;
        // A look ends when all writers of it have answered. The relay must not hold them back.
        let attachments = (!self.looking).then_some(self.attachments);
        async move {
            let mut file = match object {
                Ok(object) => read.open_file(&object, key, limit).await,
                Err(error) => Err(error),
            };
            if let (Some(attachments), Ok(LogFile::Found(file))) = (attachments, &mut file) {
                file.checked = attachments.check(&file.bytes).await;
            }
            (index, limit, file)
        }
        .boxed()
    }
}
