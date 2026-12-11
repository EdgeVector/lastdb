//! HTTP client for `/relay/v1/log/*`, speaking the types of [`relay_protocol`].

mod http;
mod http_metrics;
mod reset;
mod segments;

pub(super) use http::CallError;
pub(super) use segments::ReadEntry;

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use mutation_log::{DatabaseId, DeviceId, SignedEntry};
use relay_protocol::{
    LogAppend, LogAppendAnswer, LogAppendRequest, LogChanged, LogChangedRequest, LogStreams,
    LogStreamsRequest, LogTrim, LogTrimRequest,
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
    pub(super) device_id: String,
    pub(super) head_seq: u64,
    pub(super) head_hash: String,
}

impl StreamHead {
    pub(super) fn is(&self, writer: &str, device: &str) -> bool {
        self.writer == writer && self.device_id == device
    }

    pub(super) fn row(&self) -> String {
        format!("{}:{}", self.writer, self.device_id)
    }
}

pub(super) struct RelayClient {
    pub(super) base: String,
    pub(super) signing_key: SigningKey,
    pub(super) node_key_hex: String,
    pub(super) device_id: String,
    pub(super) http: reqwest::Client,
    /// Presigned upload client: no total/read timeout (watched by `blob_transfer`), no idle pool.
    pub(super) transfer: reqwest::Client,
    /// Presigned download client: [`relay_transfer::STALL_TIMEOUT`] per read, no idle pool.
    pub(super) download: reqwest::Client,
    /// The account of what this device put, for a client that syncs a home. A client that only
    /// reads has none.
    pub(super) usage: Option<super::usage::Ledger>,
    /// The contract revision the relay named on its last answer (0 when it named none), or
    /// `None` before the relay answered. See [`Self::announced_revision`].
    revision: Mutex<Option<u32>>,
    /// Typed protocol refusals observed by this client, indexed by the signed request's database.
    upgrades: Mutex<HashMap<String, String>>,
    /// Permanent non-transient 4xx refusal status observed by this client, indexed by database id.
    permanent: Mutex<HashMap<String, u16>>,
    /// Highest confirmed relay `head_seq` observed for this device's own stream, per database id.
    own_heads: Mutex<HashMap<String, u64>>,
}

impl RelayClient {
    pub(super) fn new(
        base: &str,
        signing_key: SigningKey,
        node_key_hex: String,
        device_id: &mutation_log::DeviceId,
    ) -> Result<Self, String> {
        // trace-egress: public — relay gates by grants; node key only in signed headers.
        let http = reqwest::Client::builder()
            .user_agent(relay_protocol::user_agent(crate::version::build_version()))
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(4)
            .build()
            .map_err(|e| format!("relay http client: {e}"))?;
        let resolver = super::blob_transfer::dns_resolver(base);
        let transfer =
            relay_transfer::upload_client_with_resolver(Some(std::sync::Arc::clone(&resolver)))?;
        let download = relay_transfer::download_client_with_resolver(Some(resolver))?;
        Ok(Self {
            base: base.trim_end_matches('/').to_owned(),
            signing_key,
            node_key_hex,
            device_id: device_id.to_string(),
            http,
            transfer,
            download,
            usage: None,
            revision: Mutex::new(None),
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
                (header.node_key.to_hex() == self.node_key_hex
                    && header.device_id.to_hex() == self.device_id)
                    .then_some(header.writer_seq)
            })
            .max();
        if let Some(seq) = max_seq {
            self.note_own_head(database_id, seq);
        }
    }

    /// The contract revision the relay named on its last answer, `Some(0)` for a relay from
    /// before revisions, and `None` when the relay has not answered this client yet. A node asks
    /// `relay_protocol::supports` with it before it uses an addition.
    pub(super) fn announced_revision(&self) -> Option<u32> {
        *self
            .revision
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Keep the revision of one answer. A 200 answer is the relay's own, so one with no revision
    /// header is a relay from before revisions (0). Any other answer counts only when it names a
    /// valid revision: a gateway or proxy in front of the relay can answer for it with no header
    /// or an unrelated one.
    fn note_answer(&self, success: bool, headers: &reqwest::header::HeaderMap) {
        let named = headers
            .get(relay_protocol::answer_headers::REVISION)
            .and_then(|value| value.to_str().ok())
            .and_then(relay_protocol::parse_revision);
        if let Some(revision) = named.or(success.then_some(0)) {
            *self
                .revision
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(revision);
        }
    }

    /// A client for the relay at `base` with this node's keys and device id.
    pub(super) fn for_host(host: &crate::host::Host, base: &str) -> Result<Self, String> {
        let signing_key = SigningKey::from_bytes(&host.keypair.secret_key_bytes());
        let node_key_hex =
            mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex();
        let device_id = super::device::device_id(&host.home)?;
        let mut client = Self::new(base, signing_key, node_key_hex, &device_id)?;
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
        let values = entries
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CallError::text("cannot encode signed entry"))?;
        let request = LogAppendRequest::entries(database_id.to_owned(), values);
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

    /// Read one writer's entries. Omit `device_id` to receive that writer's
    /// entries across every device; the response cursor carries the device.
    pub(super) async fn read(
        &self,
        database_id: &str,
        writer_key: &str,
        device_id: Option<&str>,
        from_seq: u64,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<SignedEntry>, Option<String>), String> {
        let page = self
            .read_page(database_id, writer_key, device_id, from_seq, cursor, limit)
            .await?;
        let entries = page.entries.into_iter().map(|item| item.entry).collect();
        Ok((entries, page.cursor))
    }

    /// Ask the relay to drop what the snapshot entry `writer_seq` of the snapshot stream
    /// `device_id` covers, and the snapshot entries and files older than it. The relay reads
    /// that entry itself. `true` when it has nothing more to drop, `false` when it stopped
    /// at its work limit for one call and a repeat continues.
    pub(super) async fn trim(
        &self,
        database_id: &str,
        device_id: &str,
        writer_seq: u64,
    ) -> Result<bool, String> {
        let request = LogTrimRequest {
            database_id: database_id.to_owned(),
            device_id: device_id.to_owned(),
            writer_seq,
        };
        let answer = self.call::<LogTrim>(&request).await?;
        if let Some(usage) = &self.usage {
            usage.released(database_id, &answer)?;
        }
        Ok(answer.done)
    }

    /// The device streams of `writer_key` and how far each reaches: for each,
    /// the contiguous head (the highest `writer_seq` such that every seq from 1
    /// up to it is on the relay) and the hash of that entry. A writer with no
    /// stream gives an empty list. Access is the access of an all-devices
    /// `log.read` of the same writer.
    pub(super) async fn streams(
        &self,
        database_id: &str,
        writer_key: &str,
    ) -> Result<Vec<StreamHead>, String> {
        self.streams_for(database_id, Some(writer_key)).await
    }

    /// The streams of every writer in a database. Grant-only ListStreams admits every reader.
    pub(super) async fn all_streams(&self, database_id: &str) -> Result<Vec<StreamHead>, String> {
        self.streams_for(database_id, None).await
    }

    /// List the streams reclaim inspects and fences: every writer (including expired grants) when
    /// any write grant exists (`fence_members`), and only the publisher's own streams otherwise.
    pub(super) async fn reclaim_streams(
        &self,
        database_id: &str,
        publisher: &str,
        fence_members: bool,
    ) -> Result<Vec<StreamHead>, String> {
        if fence_members {
            self.all_streams(database_id).await
        } else {
            self.streams(database_id, publisher).await
        }
    }

    /// `log.changed` for `database_ids` (at most 64): each database the relay answered, with its
    /// version, or `None` when the relay gave none. A database the answer does not name, or names
    /// twice, is left out.
    pub(super) async fn changed(
        &self,
        database_ids: &[String],
    ) -> Result<std::collections::BTreeMap<String, Option<String>>, String> {
        let Some(first) = database_ids.first() else {
            return Ok(std::collections::BTreeMap::new());
        };
        let request = LogChangedRequest {
            database_id: first.clone(),
            databases: database_ids.to_vec(),
        };
        let answer = self.call::<LogChanged>(&request).await?;
        let mut versions = std::collections::BTreeMap::new();
        for item in answer.databases {
            if database_ids.contains(&item.database_id)
                && item
                    .version
                    .as_deref()
                    .is_none_or(|version| mutation_log::EntryHash::from_hex(version).is_ok())
            {
                versions.insert(item.database_id, item.version);
            }
        }
        Ok(versions)
    }

    async fn streams_for(
        &self,
        database_id: &str,
        scope: Option<&str>,
    ) -> Result<Vec<StreamHead>, String> {
        let request = LogStreamsRequest {
            database_id: database_id.to_owned(),
            writer_key: scope.map(str::to_owned),
        };
        let streams = self
            .call::<LogStreams>(&request)
            .await?
            .streams
            .into_iter()
            .map(|head| {
                let writer = match (scope, head.writer_key.as_deref()) {
                    (Some(requested), Some(returned)) if requested != returned => {
                        return Err("unexpected stream writer".to_owned())
                    }
                    (Some(requested), _) => requested,
                    (None, Some(returned)) => returned,
                    (None, None) => return Err("stream listing omitted the writer".to_owned()),
                };
                mutation_log::NodeKey::from_hex(writer).map_err(|_| "invalid stream writer")?;
                mutation_log::DeviceId::from_hex(&head.device_id)
                    .map_err(|_| "invalid stream device")?;
                mutation_log::EntryHash::from_hex(&head.head_hash)
                    .map_err(|_| "invalid stream head hash")?;
                Ok(StreamHead {
                    writer: writer.to_owned(),
                    device_id: head.device_id,
                    head_seq: head.head_seq,
                    head_hash: head.head_hash,
                })
            })
            .collect::<Result<Vec<StreamHead>, String>>()?;
        if scope.is_none() || scope == Some(self.node_key_hex.as_str()) {
            let own = streams
                .iter()
                .find(|stream| stream.is(&self.node_key_hex, &self.device_id))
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
    let node_key_hex =
        mutation_log::Hex32::from_bytes(signing_key.verifying_key().to_bytes()).to_hex();
    let device_id = DeviceId::from_bytes([3u8; 32]);
    let client = RelayClient::new(base, signing_key, node_key_hex, &device_id)?;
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
