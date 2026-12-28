//! The sync preference belongs to this installation, outside snapshots and credentials.
use os_compat::unix::fs::DirBuilderExt;
use std::io::ErrorKind;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use disk_format::layout::{LOG_SYNC_DIR, LOG_SYNC_DISABLED_FILE};
use lastdb_cloud_api::auth::{PaymentStatusResponse, MAX_AUTH_JSON_BYTES, PAYMENTS_STATUS_PATH};

use crate::cloud_backup_client::{build_shared_http_client, https, read_bounded_bytes};
use crate::profile::private_fs;

// Never put an authenticated payment session URL in ordinary responses.
macro_rules! payment_help {
    () => {
        "https://cloud.lastdb.com/billing"
    };
}
pub const PAYMENT_HELP_URL: &str = payment_help!();
#[must_use]
pub fn billing_page(environment: Option<&str>) -> &'static str {
    if environment == Some("dev") {
        crate::profile::endpoints::dev_billing_page().unwrap_or(PAYMENT_HELP_URL)
    } else {
        PAYMENT_HELP_URL
    }
}
pub const PAYMENT_FAILED_MESSAGE: &str = concat!(
    "Payment failed. Cloud uploads and downloads are paused. Local changes stay queued. Cloud copies may be permanently deleted after 30 days of nonpayment. The owner can run 'lastdb cloud payment portal' to pay, or 'lastdb cloud payment checkout' if the subscription ended. Then run 'lastdb cloud payment status'. Payment help: ", payment_help!());
pub const PAYMENT_REQUIRED_MESSAGE: &str = concat!(
    "active paid cloud subscription required — run 'lastdb cloud payment checkout' first. Payment help: ", payment_help!());

/// True while `until_ms` (Unix milliseconds) is in the future and no more than `window` away.
#[must_use]
pub fn free_months_end_within(until_ms: u64, window: Duration) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis());
    let until = u128::from(until_ms);
    until > now && until - now <= window.as_millis()
}

/// Only an absent marker enables transfers. Keep capture and credentials intact while off.
#[must_use]
pub fn sync_enabled(home: &Path) -> bool {
    matches!(home.join(LOG_SYNC_DIR).join(LOG_SYNC_DISABLED_FILE).symlink_metadata(),
        Err(e) if e.kind() == ErrorKind::NotFound)
}

/// Persist a device-local preference. The caller wakes the daemon.
///
/// # Errors
/// Refuses an unsafe home or a preference that cannot be made durable.
pub fn set_sync_enabled(home: &Path, enabled: bool) -> Result<(), String> {
    let root = home
        .canonicalize()
        .map_err(|_| "cannot open the LastDB home")?;
    crate::offline_home::require_owned_directory(&crate::offline_home::open_directory(&root)?)?;
    let dir = root.join(LOG_SYNC_DIR);
    if let Err(e) = std::fs::DirBuilder::new().mode(0o700).create(&dir) {
        if e.kind() != ErrorKind::AlreadyExists {
            return Err("cannot create the sync directory".into());
        }
    }
    crate::offline_home::require_owned_directory(&crate::offline_home::open_directory(&dir)?)?;
    let marker = dir.join(LOG_SYNC_DISABLED_FILE);
    if enabled {
        private_fs::remove_private(&marker)
    } else {
        private_fs::write_private(&marker, &[])
    }
    .map_err(|e| format!("cannot save the cloud sync preference: {e}"))?;
    Ok(())
}

/// One bounded attempt per home. Never forward a saved bearer token to a custom relay.
pub(crate) async fn refresh_billing(home: &Path, relay: &str) -> Option<PaymentStatusResponse> {
    let saved = super::load_verified_cloud_credentials(home).ok()??;
    let owner = saved.expected_account_id?;
    let api = saved.api_url.trim_end_matches('/');
    if api != relay.trim_end_matches('/') || !sync_enabled(home) {
        return None;
    }
    let url = https(&format!("{api}{PAYMENTS_STATUS_PATH}")).ok()?;
    let response = build_shared_http_client()
        .ok()?
        .get(url.clone())
        .timeout(Duration::from_secs(10))
        .bearer_auth(saved.api_key.as_str())
        .send()
        .await
        .ok()?;
    if response.url() != &url || !response.status().is_success() {
        return None;
    }
    let status = response.status().as_u16();
    let bytes = read_bounded_bytes(response, MAX_AUTH_JSON_BYTES as u64)
        .await
        .ok()?;
    let answer = lastdb_cloud_api::decode::decode_json_reply::<
        lastdb_cloud_api::route::PaymentsStatusRoute,
    >(status, &bytes)
    .ok()?;
    (answer.configured && answer.account_id == owner).then_some(answer)
}
