//! Page one signed stream from the first missing position. Every database uses the same reader.

use std::collections::VecDeque;

use super::relay::{read_request, LogReadError, Page, RelayClient};
use mutation_log::{NodeKey, SignedEntry, StreamId};
use relay_protocol::{LogReadAnswer, ReadItem};

const PAGE: u32 = relay_protocol::MAX_BATCH_U32;
const EMPTY_PAGE_LIMIT: usize = 256;
/// Entries in each item of a page, on average, up to which [`StreamReader::ranges`] is used. Ranges
/// take this many times the requests that pages need, and are sent together, while each page
/// waits for the one before it. A device that writes often uploads a few entries in each item.
const SMALL_ITEM_ENTRIES: usize = 4;

pub(super) struct StreamReader {
    pub(super) writer: String,
    pub(super) device: String,
    next: Option<u64>,
    through: Option<u64>,
    cursor: Option<String>,
    page_size: u32,
    buffered: VecDeque<SignedEntry>,
    /// The next page, when a caller read it ahead ([`Self::next_page`]).
    given: Option<Page>,
    /// The entries and the items of the pages read so far. One page of larger items says little
    /// about the rest of a stream, and a change to pages drops the ranges that were read ahead.
    held: (usize, usize),
    /// The items that a range of positions is likely to take, from what the items read so far
    /// held. `None` when they held more than [`SMALL_ITEM_ENTRIES`] each ([`Self::ranges`]).
    range_items: Option<u32>,
}

/// The request of one page of a stream.
#[derive(Clone)]
pub(super) struct PageRequest {
    writer: String,
    device: String,
    first: u64,
    through: Option<u64>,
    cursor: Option<String>,
    limit: u32,
    /// The request is for the positions `first` through `through` only ([`StreamReader::ranges`]).
    range: bool,
}

impl PageRequest {
    pub(super) async fn read(
        &self,
        database: &str,
        client: &RelayClient,
    ) -> Result<Page, LogReadError> {
        let answer = self.list(database, client).await?;
        self.open(answer, client).await
    }

    pub(super) async fn list(
        &self,
        database: &str,
        client: &RelayClient,
    ) -> Result<LogReadAnswer, LogReadError> {
        let mut answer = self.ask(database, client).await?;
        if self.range {
            // The range can take more items than were asked for. Each item holds a position of it.
            while answer.entries.len() < PAGE as usize {
                let Some(rest) = self.after(&answer) else {
                    break;
                };
                let more = rest.ask(database, client).await?;
                if more.entries.is_empty() {
                    break;
                }
                answer.entries.extend(more.entries);
                answer.cursor = more.cursor;
            }
            // What starts after the range is in the answer to another request.
            answer.entries.retain(|item| match item {
                ReadItem::Entry { entry } => self.holds(entry.header().seq),
                ReadItem::Segment { segment } => self.holds(segment.first_seq),
                ReadItem::Unknown => true,
            });
            answer.cursor = None;
        }
        Ok(answer)
    }

    async fn ask(
        &self,
        database: &str,
        client: &RelayClient,
    ) -> Result<LogReadAnswer, LogReadError> {
        client
            .list_page(&read_request(
                database,
                &self.writer,
                Some(&self.device),
                self.first,
                self.cursor.as_deref(),
                self.limit,
            ))
            .await
    }

    fn holds(&self, seq: u64) -> bool {
        self.through.is_none_or(|through| seq <= through)
    }

    pub(super) async fn open(
        &self,
        answer: LogReadAnswer,
        client: &RelayClient,
    ) -> Result<Page, LogReadError> {
        let mut page = client
            .open_page(answer, &self.writer, Some(&self.device), self.first)
            .await?;
        if self.range {
            page.entries
                .retain(|item| self.holds(item.entry.header().seq));
        }
        Ok(page)
    }

    /// The request after the one that got `answer`. The answer names the last position of each
    /// item, so no segment has to be opened first.
    pub(super) fn after(&self, answer: &LogReadAnswer) -> Option<Self> {
        let last = match answer.entries.last()? {
            ReadItem::Entry { entry } => entry.header().seq,
            ReadItem::Segment { segment } => segment.last_seq,
            ReadItem::Unknown => return None,
        };
        let first = last.checked_add(1)?;
        if self.through.is_some_and(|through| first > through) {
            return None;
        }
        Some(Self {
            first,
            cursor: Some(answer.cursor.clone()?),
            ..self.clone()
        })
    }
}

/// The items to ask for in a range of [`PAGE`] positions, when the pages so far held `entries` in
/// `items`: their share of the positions and a quarter more. An item is a presigned request of
/// about a kilobyte, so asking for many that start after the range costs more than what is in it.
fn range_items(entries: usize, items: usize) -> Option<u32> {
    if entries > SMALL_ITEM_ENTRIES * items {
        return None;
    }
    let share = (PAGE as usize * items * 5).div_ceil(entries.max(1) * 4);
    Some(u32::try_from(share).unwrap_or(PAGE).clamp(1, PAGE))
}

impl StreamReader {
    pub(super) fn new(writer: &str, device: &str, first: u64, through: Option<u64>) -> Self {
        Self {
            writer: writer.to_owned(),
            device: device.to_owned(),
            next: Some(first).filter(|seq| through.is_none_or(|limit| *seq <= limit)),
            through,
            cursor: None,
            page_size: PAGE,
            buffered: VecDeque::new(),
            given: None,
            held: (0, 0),
            range_items: None,
        }
    }

    pub(super) fn stop(&mut self) {
        self.next = None;
        self.buffered.clear();
        self.given = None;
    }

    pub(super) fn front(&self) -> Option<(u64, NodeKey, StreamId, u64)> {
        let h = self.buffered.front()?.header();
        Some((h.time_ms, h.signer, h.stream, h.seq))
    }

    pub(super) fn pop(&mut self) -> Option<SignedEntry> {
        self.buffered.pop_front()
    }

    pub(super) fn peek_batch(
        &self,
        limit: usize,
        pred: impl Fn(&SignedEntry) -> bool,
    ) -> Vec<SignedEntry> {
        self.buffered
            .iter()
            .take(limit)
            .take_while(|entry| pred(entry))
            .cloned()
            .collect()
    }

    pub(super) fn next_seq(&self) -> Option<u64> {
        self.next
    }

    pub(super) fn listed_head(&self) -> Option<u64> {
        self.through
    }

    /// True when [`Self::fill`] would ask the relay: nothing is buffered and more is due.
    pub(super) fn needs_page(&self) -> bool {
        self.buffered.is_empty() && self.next.is_some()
    }

    /// The request that [`Self::fill`] would send once nothing is buffered. A caller can read
    /// it early and [`give`](Self::give) the page, which is checked like any other.
    pub(super) fn next_page(&self) -> Option<PageRequest> {
        self.next.map(|first| self.request(first, self.page_size))
    }

    /// The requests for the rest of the stream, one for each [`PAGE`] positions, when they can be
    /// sent together: no request needs the cursor in the answer to another. Each asks for the items
    /// its range is likely to take, and for the rest when it takes more. `None` when the end of
    /// the stream is not known, or when the items hold many entries each: a page of them covers
    /// far more positions than a range does.
    pub(super) fn ranges(&self) -> Option<impl Iterator<Item = PageRequest> + Send + 'static> {
        let (first, through) = (self.next?, self.through?);
        let items = self.range_items.filter(|_| self.page_size == PAGE)?;
        let whole = PageRequest {
            cursor: None,
            range: true,
            ..self.request(first, items)
        };
        let starts = std::iter::successors(Some(first), move |start| {
            start
                .checked_add(u64::from(PAGE))
                .filter(|next| *next <= through)
        });
        Some(starts.map(move |start| PageRequest {
            first: start,
            through: Some(start.saturating_add(u64::from(PAGE) - 1).min(through)),
            ..whole.clone()
        }))
    }

    /// The answer to `request`, for the next [`Self::fill`]. False, and the page is dropped, when
    /// that is not the page due next.
    pub(super) fn give(&mut self, request: &PageRequest, page: Page) -> bool {
        // An empty range says nothing about why: the reader asks for that position itself.
        let continues = if request.range {
            !page.entries.is_empty()
        } else {
            self.cursor == request.cursor
        };
        let due = self.next == Some(request.first) && continues;
        if due {
            self.given = Some(page);
        }
        due
    }

    /// True when a page read ahead waits for the next [`Self::fill`].
    pub(super) fn has_given(&self) -> bool {
        self.given.is_some()
    }

    fn request(&self, first: u64, limit: u32) -> PageRequest {
        PageRequest {
            writer: self.writer.clone(),
            device: self.device.clone(),
            first,
            through: self.through,
            cursor: self.cursor.clone(),
            limit,
            range: false,
        }
    }

    pub(super) async fn fill(
        &mut self,
        database: &str,
        client: &RelayClient,
    ) -> Result<(), LogReadError> {
        match self.fill_page(database, client, self.page_size).await {
            Err(LogReadError::Missing { .. }) if self.through.is_some() && self.page_size > 1 => {
                // The failed page can include many segments. Read the next item
                // alone from a fresh position before treating it as missing.
                self.page_size = 1;
                self.cursor = None;
                self.fill_page(database, client, 1).await
            }
            result => result,
        }
    }

    /// The startup check requests one item. A normal turn reads a full page.
    pub(super) async fn fill_page(
        &mut self,
        database: &str,
        client: &RelayClient,
        limit: u32,
    ) -> Result<(), LogReadError> {
        if !self.buffered.is_empty() {
            return Ok(());
        }
        let Some(first) = self.next else {
            return Ok(());
        };
        for _ in 0..=EMPTY_PAGE_LIMIT {
            let page = match self.given.take() {
                Some(page) => page,
                None => self.request(first, limit).read(database, client).await?,
            };
            let continuation = page.cursor;
            let inline = page.entries.iter().filter(|item| item.inline_bytes > 0);
            let items = inline.count() + page.segments.len();
            self.held.0 += page.entries.len();
            self.held.1 += items;
            self.range_items = range_items(self.held.0, self.held.1);
            for item in page.entries {
                let entry = item.entry;
                let Some(expected) = self.next else { break };
                let h = entry.header();
                if h.database_id.to_hex() != database
                    || h.signer.to_hex() != self.writer
                    || h.stream.to_hex() != self.device
                {
                    return Err(LogReadError::Other(
                        "the relay returned an entry for another database or stream".into(),
                    ));
                }
                if h.seq != expected {
                    if self.through.is_none() && h.seq > expected {
                        // A stream discovered from a citation can hold entries beyond a gap.
                        self.next = None;
                        break;
                    }
                    let message = format!(
                        "the relay returned sequence {} where {expected} was due",
                        h.seq
                    );
                    if h.seq > expected {
                        return Err(LogReadError::Missing {
                            through: Some(h.seq - 1),
                            message,
                        });
                    }
                    return Err(LogReadError::Other(message));
                }
                self.next = expected
                    .checked_add(1)
                    .filter(|seq| self.through.is_none_or(|limit| *seq <= limit));
                self.buffered.push_back(entry);
            }
            if self.buffered.is_empty() && continuation.is_some() && self.cursor == continuation {
                return Err(LogReadError::Other(
                    "relay log.read cursor did not advance".into(),
                ));
            }
            self.cursor = continuation;
            if self.cursor.is_none() && self.through.is_none() {
                self.next = None;
            }
            if !self.buffered.is_empty() || self.next.is_none() {
                return Ok(());
            }
            if self.cursor.is_none() {
                if page.unsupported {
                    return Err(LogReadError::Other(
                        "a log entry requires a newer LastDB".into(),
                    ));
                }
                return Err(LogReadError::Missing {
                    through: None,
                    message: "the relay holds fewer entries of a stream than it reports".into(),
                });
            }
        }
        Err(LogReadError::Other(
            "relay log.read returned too many empty pages".into(),
        ))
    }
}
