//! Hosted stream discovery. A successful, signed listing can authorize short-lived
//! reads of one private object. Every lookup fetches the file again. Any doubt
//! sends the caller back to the signed relay request for that database.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use mutation_log::SignedEntry;
use relay_protocol::{
    discovery::{Index, LEASE, MAX_BYTES, REQUEST},
    Endpoint, LogStreams, LogStreamsRequest, StreamHead,
};
use reqwest::{header::HeaderValue, Url};

use super::{http_metrics::record_discovery, RelayClient};

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_LEASES: usize = 2 * relay_protocol::MAX_CHANGED_DATABASES;
const MAX_URL_BYTES: usize = 4096;

// Embedded sync constructs new clients on each turn. Bind each in-memory grant
// to the exact relay, node, device and database that received it.
#[derive(PartialEq, Eq, Hash)]
struct Scope {
    base: String,
    signer: String,
    device: String,
    database: String,
}

// Never log, serialize or persist a grant. R2 enforces the signed expiry even
// when the relay cuts a grant shorter than LEASE.
struct Lease {
    url: Arc<Url>,
    until: Instant,
    heads: Vec<StreamHead>,
    snapshot: Option<(Instant, SignedEntry)>,
}

fn leases() -> MutexGuard<'static, HashMap<Scope, Lease>> {
    static LEASES: LazyLock<Mutex<HashMap<Scope, Lease>>> = LazyLock::new(Mutex::default);
    let mut leases = LEASES.lock().unwrap_or_else(PoisonError::into_inner);
    let now = Instant::now();
    leases.retain(|_, lease| now < lease.until);
    leases
}

impl RelayClient {
    pub(super) fn hosted_discovery(&self) -> bool {
        crate::profile::endpoints::environment_for_cloud_api_url(&self.base).is_some()
    }

    fn discovery_scope(&self, database_id: &str) -> Scope {
        Scope {
            base: self.base.clone(),
            signer: self.signer_hex.clone(),
            device: self.stream.clone(),
            database: database_id.to_owned(),
        }
    }

    pub(super) fn forget_discovery(&self, database_id: &str) {
        leases().remove(&self.discovery_scope(database_id));
    }

    pub(in crate::log_sync) fn has_discovery(&self, database_id: &str) -> bool {
        leases().contains_key(&self.discovery_scope(database_id))
    }

    /// Only ordinary reads may use discovery. A listing that fences cleanup,
    /// publication or reset always asks the relay and drops any older snapshot.
    pub(super) async fn stream_listing(
        &self,
        request: &LogStreamsRequest,
        use_discovery: bool,
    ) -> Result<Vec<StreamHead>, super::CallError> {
        let id = &request.database_id;
        if !use_discovery || !self.hosted_discovery() || request.check().is_err() {
            self.forget_discovery(id);
            return Ok(self.call::<LogStreams>(request).await?.streams);
        }
        let mut streams = if let Some(index) = self.discover(id, true).await {
            index.streams
        } else {
            // A restore or a new member starts with one writer. All active v5
            // readers can list the database. Use that listing to get the URL,
            // then read the signed snapshot directly before selecting the writer.
            let signed = self.bootstrap_discovery(id).await?;
            if request.signer.is_some() {
                self.discover(id, true)
                    .await
                    .map_or(signed, |index| index.streams)
            } else {
                signed
            }
        };
        if let Some(signer) = &request.signer {
            streams.retain(|head| head.signer.as_ref() == Some(signer));
        }
        Ok(streams)
    }

    async fn bootstrap_discovery(&self, id: &str) -> Result<Vec<StreamHead>, super::CallError> {
        self.forget_discovery(id);
        let request = LogStreamsRequest {
            database_id: id.to_owned(),
            signer: None,
        };
        let until = Instant::now() + LEASE;
        let (answer, _, header) = self
            .call_with_discovery::<LogStreams>(&request, LogStreams::ROUTE.path(), Some(REQUEST))
            .await?;
        if let Some(url) = header.as_ref().and_then(|h| self.discovery_url(h)) {
            let mut grants = leases();
            // Each head in a full index names at least three 64-byte hex strings.
            if grants.len() < MAX_LEASES && answer.streams.len() <= MAX_BYTES / (3 * 64) {
                grants.insert(
                    self.discovery_scope(id),
                    Lease {
                        url: Arc::new(url),
                        until,
                        heads: answer.streams.clone(),
                        snapshot: None,
                    },
                );
            }
        }
        Ok(answer.streams)
    }

    fn discovery_url(&self, header: &HeaderValue) -> Option<Url> {
        let raw = header.to_str().ok()?;
        if raw.len() > MAX_URL_BYTES {
            return None;
        }
        relay_transfer::validate_presigned_url(&self.base, raw).ok()?;
        let url = Url::parse(raw).ok()?;
        (url.scheme() == "https" && url.query().is_some()).then_some(url)
    }

    async fn fetch_index(&self, url: &Url, id: &str) -> Option<(Index, usize)> {
        // The guarded download client rejects redirects and private DNS answers.
        // No node credentials are sent and no provider errors leave this method.
        let mut response = self
            .download
            .get(url.as_str())
            .timeout(LOOKUP_TIMEOUT)
            .header(reqwest::header::CACHE_CONTROL, "no-cache")
            .send()
            .await
            .ok()?;
        if response.status() != reqwest::StatusCode::OK
            || response
                .content_length()
                .is_some_and(|size| size > MAX_BYTES as u64)
        {
            return None;
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len().saturating_add(chunk.len()) > MAX_BYTES {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        let index = Index::decode(&bytes, id)?;
        // An append here can be newer than the listing that granted this URL.
        if let Some(own) = self.known_own_head(id).filter(|seq| *seq > 0) {
            if !index.streams.iter().any(|head| {
                head.signer.as_ref() == Some(&self.signer_hex)
                    && head.stream == self.stream
                    && head.head_seq >= own
            }) {
                return None;
            }
        }
        Some((index, bytes.len()))
    }

    /// Compare against the last accepted heads under the lock. A slower GET
    /// cannot replace a newer listing or outlive a reset or a grant renewal.
    pub(super) async fn discover(&self, id: &str, for_listing: bool) -> Option<Index> {
        if self.usage.as_ref().is_some_and(|home| !home.sync_enabled()) {
            return None;
        }
        let scope = self.discovery_scope(id);
        let url = Arc::clone(&leases().get(&scope)?.url);
        let read = self.fetch_index(&url, id).await;
        let mut grants = leases();
        let lease = grants.get_mut(&scope)?;
        if !Arc::ptr_eq(&url, &lease.url) {
            return None;
        }
        let Some((index, bytes, advanced)) = read.and_then(|(index, bytes)| {
            let advanced = index.advanced_from(&lease.heads)?;
            Some((index, bytes, advanced))
        }) else {
            grants.remove(&scope);
            return None;
        };
        if advanced {
            lease.heads.clone_from(&index.streams);
        }
        lease.snapshot = if for_listing {
            index.snapshot.clone().map(|frame| (Instant::now(), frame))
        } else {
            None
        };
        drop(grants);
        record_discovery(bytes, advanced, index.snapshot.is_some());
        Some(index)
    }

    /// Serve only the exact one-entry read following a fresh discovery listing.
    /// The ordinary snapshot reader checks the frame against its own creation
    /// and the listed digest before it installs anything.
    pub(super) fn discovered_snapshot(
        &self,
        database_id: &str,
        signer: &str,
        stream: Option<&str>,
        seq: u64,
    ) -> Option<SignedEntry> {
        let stream = stream?;
        let grants = leases();
        let lease = grants.get(&self.discovery_scope(database_id))?;
        let (seen, frame) = lease.snapshot.as_ref()?;
        let head = frame.header();
        if seen.elapsed() > LOOKUP_TIMEOUT
            || head.database_id.to_hex() != database_id
            || head.signer.to_hex() != signer
            || head.stream.to_hex() != stream
            || head.seq != seq
        {
            return None;
        }
        // The creation search can also examine entry 1 of the snapshot
        // stream. Keep the same matching frame for the installation step.
        Some(frame.clone())
    }
}
