//! Capability check before minting a database with a multi-writer birth.

use crate::host::Host;
use relay_protocol::{supports, Feature};

use super::relay::RelayClient;

/// Probe the configured relay before creating a database that requires this feature.
/// A relay can announce its revision even if it has no personal birth to list yet.
pub(crate) async fn require_relay(host: &Host) -> Result<(), String> {
    let base = super::relay_base_url(&host.home)
        .ok_or("multi-writer databases require a configured relay")?;
    let client = RelayClient::for_host(host, &base)?;
    let owner = mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex();
    let result = client.streams(host.owned.default_id(), &owner).await;
    if supports(client.announced_revision(), Feature::MultiWriter) {
        return Ok(());
    }
    if client.announced_revision().is_some() {
        return Err("the configured relay does not support multi-writer databases".into());
    }
    Err(result
        .err()
        .unwrap_or_else(|| "the relay did not report its revision".into()))
}
