//! HTTP client for the relay protocol ([`relay_protocol`]). Entries travel as their frames.

mod call_error;
mod http;
mod http_metrics;

pub(super) use call_error::CallError;
pub(super) use http::{is_transient, retry_wait, sign_headers};

use std::time::Duration;

use app_identity_crypto::SigningKey;

/// Bound a hung peer so a turn ends and can try again.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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
    /// The account of what this device put, for a client that syncs a home. A client that only
    /// reads has none.
    pub(super) usage: Option<super::usage::Ledger>,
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
        let download = relay_transfer::download_client_with_resolver(Some(resolver))?;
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
            usage: None,
        })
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
}
