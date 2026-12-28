//! HTTP client for the relay protocol ([`relay_protocol`]). Entries travel as their frames.

mod changed;
mod discovery;
mod http;
mod http_metrics;
mod reset;
mod segments;

pub(super) use http::CallError;
#[cfg(feature = "direct-r2-dev")]
pub(super) use http::{is_transient, retry_wait, sign_headers};
pub(in crate::log_sync) use segments::{read_request, LogReadError, Page, ReadEntry};

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use mutation_log::{DatabaseId, SignedEntry, StreamId};
use relay_protocol::{
    LogAppend, LogAppendAnswer, LogAppendRequest, LogStreamsRequest, LogTrim, LogTrimRequest,
};

/// Bound a hung peer so the sync loop can return and re-push the log.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// CI probe budget: request timeout plus a little slack.
const HUNG_PEER_BUDGET: Duration = Duration::from_secs(45);

/// Starts the error of a read of entries that the relay dropped after a snapshot.
pub(super) const BEHIND_THE_TRIM: &str = "this device is behind history that the relay dropped after a snapshot; it takes the newest snapshot and keeps its own writes when the node starts";

/// True when `error`, of a call of the relay, says the relay could not be reached: no answer
/// came (`relay request failed`, `relay response body`), or the answer was a 5xx after the
/// client's own retries. Any other answer is the relay's word on the request.
pub(super) fn not_reached(error: &str) -> bool {
    error.contains("relay request failed: ")
        || error.contains("relay response body: ")
        || error
            .split(" HTTP ")
            .skip(1)
            .any(|answer| answer.starts_with('5'))
}

/// A contiguous relay head bound to the writer whose streams were requested.
#[derive(Clone, Debug)]
pub(super) struct StreamHead {
    pub(super) writer: String,
    pub(super) stream: String,
    pub(super) head_seq: u64,
    pub(super) head_entry_id: String,
}

impl StreamHead {
    pub(super) fn is(&self, writer: &str, device: &str) -> bool {
        self.writer == writer && self.stream == device
    }

    pub(super) fn row(&self) -> String {
        format!("{}:{}", self.writer, self.stream)
    }
}

pub(super) struct RelayClient {
    pub(super) base: String,
    /// The host of `base` that every request signature covers ([`relay_protocol::request_host`]).
    pub(super) host: String,
    pub(super) signing_key: SigningKey,
    pub(super) signer_hex: String,
    pub(super) stream: String,
    pub(super) http: reqwest::Client,
    /// Presigned upload client: no total/read timeout (watched by `blob_transfer`), no idle pool.
    pub(super) transfer: reqwest::Client,
    /// Presigned download client: [`relay_transfer::STALL_TIMEOUT`] per read, no idle pool.
    pub(super) download: reqwest::Client,
    /// Presigned download client for log segments: many small blobs over kept connections.
    pub(super) segments: reqwest::Client,
    /// The account of what this device put, for a client that syncs a home. A client that only
    /// reads has none.
    pub(super) usage: Option<super::usage::Ledger>,
    /// Typed protocol refusals observed by this client, indexed by the signed request's database.
    upgrades: Mutex<HashMap<String, String>>,
    /// Permanent non-transient 4xx refusal status observed by this client, indexed by database id.
    permanent: Mutex<HashMap<String, u16>>,
    /// Highest confirmed relay `head_seq` observed for this device's own stream, per database id.
    own_heads: Mutex<HashMap<String, u64>>,
}

/// Calls that one turn sends to the relay at once, and the connections kept open for them. Each
/// has its own connection (HTTP/1.1): over HTTP/2 all share one, and the lists of a long log then
/// arrive one after another at the speed of that one.
pub(super) const CALLS_AT_ONCE: usize = 8;

impl RelayClient {
    pub(super) fn new(
        base: &str,
        signing_key: SigningKey,
        signer_hex: String,
        stream: &mutation_log::StreamId,
    ) -> Result<Self, String> {
        // trace-egress: public — relay gates by grants; node key only in signed headers.
        let http = reqwest::Client::builder()
            .user_agent(relay_protocol::user_agent(crate::version::build_version()))
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .http1_only()
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(CALLS_AT_ONCE)
            .build()
            .map_err(|e| format!("relay http client: {e}"))?;
        let resolver = super::blob_transfer::dns_resolver(base);
        let transfer =
            relay_transfer::upload_client_with_resolver(Some(std::sync::Arc::clone(&resolver)))?;
        let download =
            relay_transfer::download_client_with_resolver(Some(std::sync::Arc::clone(&resolver)))?;
        let segments = relay_transfer::small_download_client_with_resolver(Some(resolver))?;
        let host = relay_protocol::request_host(base)
            .ok_or_else(|| format!("relay url {base} names no http or https host"))?;
        Ok(Self {
            base: base.trim_end_matches('/').to_owned(),
            host,
            signing_key,
            signer_hex,
            stream: stream.to_string(),
            http,
            transfer,
            download,
            segments,
            usage: None,
            upgrades: Mutex::default(),
            permanent: Mutex::default(),
            own_heads: Mutex::default(),
        })
    }

    /// Highest confirmed relay `head_seq` observed for this device's own stream in `database_id`.
    pub(super) fn known_own_head(&self, database_id: &str) -> Option<u64> {
        self.own_heads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(database_id)
            .copied()
    }

    /// Advance the observed relay head for this device's own stream in `database_id`.
    pub(super) fn note_own_head(&self, database_id: &str, head_seq: u64) {
        let mut heads = self
            .own_heads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = heads.entry(database_id.to_owned()).or_insert(0);
        *entry = (*entry).max(head_seq);
    }

    fn set_own_head(&self, database_id: &str, head_seq: u64) {
        self.own_heads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(database_id.to_owned(), head_seq);
    }

    fn note_own_entries(&self, database_id: &str, entries: &[SignedEntry]) {
        let max_seq = entries
            .iter()
            .filter_map(|entry| {
                let header = entry.header();
                (header.signer.to_hex() == self.signer_hex && header.stream.to_hex() == self.stream)
                    .then_some(header.seq)
            })
            .max();
        if let Some(seq) = max_seq {
            self.note_own_head(database_id, seq);
        }
    }

    /// A client for the relay at `base` with this node's keys and device id.
    pub(super) fn for_host(host: &crate::host::Host, base: &str) -> Result<Self, String> {
        let signing_key = SigningKey::from_bytes(&host.keypair.secret_key_bytes());
        let signer_hex =
            mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex();
        let stream = super::device::device_id(&host.home)?;
        let mut client = Self::new(base, signing_key, signer_hex, &stream)?;
        client.refresh_usage(host);
        Ok(client)
    }

    /// Refresh the usage ledger snapshot so dynamically opened databases are tracked.
    pub(super) fn refresh_usage(&mut self, host: &crate::host::Host) {
        self.usage = Some(super::usage::Ledger::new(&host.home, host.spool_acked()));
    }

    pub(super) async fn append(
        &self,
        database_id: &str,
        entries: &[SignedEntry],
    ) -> Result<(u64, u64), String> {
        self.append_checked(database_id, entries)
            .await
            .map_err(String::from)
    }

    pub(super) async fn append_checked(
        &self,
        database_id: &str,
        entries: &[SignedEntry],
    ) -> Result<(u64, u64), CallError> {
        let request = LogAppendRequest::entries(database_id.to_owned(), entries.to_vec());
        let (answer, _) = self.call_tracked::<LogAppend>(&request).await?;
        let (stored, duplicate) = append_counts(answer, entries.len() as u64);
        let accepted = stored.saturating_add(duplicate);
        if accepted == entries.len() as u64 {
            self.note_own_entries(database_id, entries);
        }
        if let Some(usage) = &self.usage {
            usage
                .entries_accepted(database_id, entries, accepted, false)
                .map_err(CallError::text)?;
        }
        Ok((stored, duplicate))
    }

    /// Read one writer's entries. Omit `stream` to receive that writer's
    /// entries across every device; the response cursor carries the device.
    pub(super) async fn read(
        &self,
        database_id: &str,
        signer: &str,
        stream: Option<&str>,
        from_seq: u64,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<SignedEntry>, Option<String>), String> {
        if cursor.is_none() && limit == 1 {
            if let Some(snapshot) = self.discovered_snapshot(database_id, signer, stream, from_seq)
            {
                return Ok((vec![snapshot], None));
            }
        }
        let page = self
            .read_page(database_id, signer, stream, from_seq, cursor, limit)
            .await?;
        let entries = page.entries.into_iter().map(|item| item.entry).collect();
        Ok((entries, page.cursor))
    }

    /// Ask the relay to drop what the snapshot entry `seq` of the snapshot stream
    /// `stream` covers, and the snapshot entries and files older than it. The relay reads
    /// that entry itself. `true` when it has nothing more to drop, `false` when it stopped
    /// at its work limit for one call and a repeat continues.
    pub(super) async fn trim(
        &self,
        database_id: &str,
        stream: &str,
        seq: u64,
    ) -> Result<bool, String> {
        let request = LogTrimRequest {
            database_id: database_id.to_owned(),
            stream: stream.to_owned(),
            seq,
        };
        let answer = self.call::<LogTrim>(&request).await?;
        if let Some(usage) = &self.usage {
            usage.released(database_id, &answer)?;
        }
        Ok(answer.done)
    }

    /// The device streams of `signer` and how far each reaches: for each,
    /// the contiguous head (the highest `seq` such that every seq from 1
    /// up to it is on the relay) and the hash of that entry. A writer with no
    /// stream gives an empty list. Access is the access of an all-devices
    /// `log.read` of the same writer.
    pub(super) async fn streams(
        &self,
        database_id: &str,
        signer: &str,
    ) -> Result<Vec<StreamHead>, String> {
        self.streams_for(database_id, Some(signer), true).await
    }

    /// The streams of every writer in a database. Grant-only ListStreams admits every reader.
    pub(super) async fn all_streams(&self, database_id: &str) -> Result<Vec<StreamHead>, String> {
        self.streams_for(database_id, None, true).await
    }

    /// Snapshot publication and erase must fence the current authoritative state.
    pub(super) async fn authoritative_streams(
        &self,
        database_id: &str,
    ) -> Result<Vec<StreamHead>, String> {
        self.streams_for(database_id, None, false).await
    }

    /// List the streams sweep inspects and fences: every writer (including expired grants) when
    /// any write grant exists (`fence_members`), and only the owner's own streams otherwise.
    pub(super) async fn sweep_streams(
        &self,
        database_id: &str,
        owner: &str,
        fence_members: bool,
    ) -> Result<Vec<StreamHead>, String> {
        self.streams_for(database_id, (!fence_members).then_some(owner), false)
            .await
    }

    async fn streams_for(
        &self,
        database_id: &str,
        scope: Option<&str>,
        use_discovery: bool,
    ) -> Result<Vec<StreamHead>, String> {
        let request = LogStreamsRequest {
            database_id: database_id.to_owned(),
            signer: scope.map(str::to_owned),
        };
        let streams = self
            .stream_listing(&request, use_discovery)
            .await?
            .into_iter()
            .map(|head| {
                let writer = match (scope, head.signer.as_deref()) {
                    (Some(requested), Some(returned)) if requested != returned => {
                        return Err("unexpected stream writer".to_owned())
                    }
                    (Some(requested), _) => requested,
                    (None, Some(returned)) => returned,
                    (None, None) => return Err("stream listing omitted the writer".to_owned()),
                };
                mutation_log::NodeKey::from_hex(writer).map_err(|_| "invalid stream writer")?;
                mutation_log::StreamId::from_hex(&head.stream)
                    .map_err(|_| "invalid stream device")?;
                mutation_log::EntryId::from_hex(&head.head_entry_id)
                    .map_err(|_| "invalid stream head hash")?;
                Ok(StreamHead {
                    writer: writer.to_owned(),
                    stream: head.stream,
                    head_seq: head.head_seq,
                    head_entry_id: head.head_entry_id,
                })
            })
            .collect::<Result<Vec<StreamHead>, String>>()?;
        if scope.is_none() || scope == Some(self.signer_hex.as_str()) {
            let own = streams
                .iter()
                .find(|stream| stream.is(&self.signer_hex, &self.stream))
                .map_or(0, |stream| stream.head_seq);
            self.set_own_head(database_id, own);
        }
        Ok(streams)
    }
}

/// `(stored, duplicate)` in entries for an append of `sent` entries. Under `relay_protocol`,
/// `answer.stored` already counts duplicate entries; only a pre-revision relay that leaves
/// `stored == 0` when `duplicate` is true reports the count through `duplicate` alone.
fn append_counts(answer: LogAppendAnswer, sent: u64) -> (u64, u64) {
    if answer.duplicate && answer.stored == 0 {
        (0, sent)
    } else {
        (answer.stored, 0)
    }
}

/// CI: append against a hung `base` must error inside [`HUNG_PEER_BUDGET`].
pub async fn hung_relay_must_timeout(base: &str) -> Result<Duration, String> {
    let signing_key = SigningKey::from_bytes(&[7u8; 32]);
    let signer_hex =
        mutation_log::Hex32::from_bytes(signing_key.verifying_key().to_bytes()).to_hex();
    let stream = StreamId::from_bytes([3u8; 32]);
    let client = RelayClient::new(base, signing_key, signer_hex, &stream)?;
    let database_id = DatabaseId::from_bytes([9u8; 32]).to_hex();
    let started = Instant::now();
    match client.append(&database_id, &[]).await {
        Err(_) => {
            let elapsed = started.elapsed();
            if elapsed <= HUNG_PEER_BUDGET {
                Ok(elapsed)
            } else {
                Err(format!(
                    "hung peer error took {:.3}s, over {}s",
                    elapsed.as_secs_f64(),
                    HUNG_PEER_BUDGET.as_secs()
                ))
            }
        }
        Ok(_) => Err("hung peer accepted an empty append".into()),
    }
}
