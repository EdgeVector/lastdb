//! Select the DEV transport before serving requests. The persistent marker
//! prevents an older or default launch from draining this spool to the relay.
use super::{persist_new, service, DevSupervisor};
use crate::host::{Host, R2_MODE};
use crate::profile::endpoints::Environment;
use app_identity_crypto::hex_lower;
use disk_format::layout::DATABASES_DIR;
use os_compat::unix::fs::MetadataExt;
use std::path::Path;

/// Whether this is a signed DEV-only nightly build. Such a build selects DEV for a fresh or
/// marked home with no environment setting.
#[must_use]
pub fn signed_dev_nightly_build() -> bool {
    let sha = option_env!("GITHUB_SHA").unwrap_or_default();
    if !cfg!(all(target_os = "macos", target_arch = "aarch64"))
        || sha.len() != 40
        || !sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || option_env!("LASTDB_SIGNED_DEV_TRANSPORT") != Some("1")
        || option_env!("NIGHTLY_DEV_ONLY") != Some("true")
        || option_env!("LASTDB_APPLE_TEAM_ID").is_none_or(|id| id.trim().is_empty())
        || option_env!("GITHUB_ACTIONS") != Some("true")
        || option_env!("RUNNER_ENVIRONMENT") != Some("github-hosted")
        || option_env!("GITHUB_REPOSITORY") != Some("EdgeVector/lastdb")
        || option_env!("GITHUB_JOB") != Some("build")
        || option_env!("GITHUB_EVENT_NAME") != Some("workflow_dispatch")
        || option_env!("GITHUB_REF") != Some("refs/heads/main")
        || option_env!("GITHUB_REF_PROTECTED") != Some("true")
        || option_env!("GITHUB_WORKFLOW_SHA") != Some(sha)
        || option_env!("SOURCE_SHA") != Some(sha)
        || option_env!("GITHUB_WORKFLOW_REF")
            != Some("EdgeVector/lastdb/.github/workflows/nightly-release.yml@refs/heads/main")
    {
        return false;
    }
    let Some((core, suffix)) = env!("FOLDDB_BUILD_VERSION").split_once("-nightly.") else {
        return false;
    };
    let Some((date, source)) = suffix.split_once(".g") else {
        return false;
    };
    core == env!("CARGO_PKG_VERSION")
        && date.len() == 8
        && date.bytes().all(|b| b.is_ascii_digit())
        && source == &sha[..9]
}

/// Infer DEV only for a fresh or marked home, and only when the caller names
/// the DEV cloud API or this is a signed DEV-only nightly build.
pub(super) fn prepare_environment(home: &Path, dev_relay: bool) {
    if !(dev_relay || signed_dev_nightly_build())
        || Environment::from_env_or_pinned().is_some()
        || ["LASTDB_ENV", "LASTDB_CLOUD_ENV"]
            .iter()
            .any(|name| std::env::var_os(name).is_some())
    {
        return;
    }
    let marked = home.join(R2_MODE).is_file();
    let dev_credentials = match crate::cloud::load_saved_credentials(home) {
        Ok(None) => true,
        Ok(Some(saved)) => {
            crate::profile::endpoints::environment_for_cloud_api_url(&saved.api_url)
                == Some(Environment::Dev)
        }
        Err(_) => false,
    };
    // An embedded node that names the DEV relay selects DEV for the home it already has
    // too, as one that names the PROD relay does: that home can then move.
    if dev_credentials && (dev_relay || marked || super::auto::fresh(home)) {
        let _ = crate::profile::endpoints::set_home_environment(Environment::Dev);
    }
}

/// The environment this process serves Direct Sync in. The home, the credentials, the read
/// origin and the relay all belong to it.
///
/// # Errors
/// The selections of an environment differ, a relay override is set, or the
/// environment has no read origin.
pub fn require_environment() -> Result<Environment, String> {
    // A normal install names no environment: that is PROD, as for every other endpoint.
    let environment = Environment::from_env_or_prod();
    let agree = ["LASTDB_ENV", "LASTDB_CLOUD_ENV"].iter().all(|name| {
        std::env::var_os(name).is_none_or(|value| {
            let value = value.to_str().map(str::trim);
            value.and_then(|s| Environment::try_from_str(s).ok()) == Some(environment)
        })
    });
    if !agree {
        return Err("Direct Sync needs one selected environment".into());
    }
    let named = |name| std::env::var_os(name).is_some();
    // A relay on this machine serves Direct Sync itself. Any other relay is only the environment's.
    let local = crate::cloud::local_relay().is_some();
    if named("LASTDB_PROD_RELAY_URL")
        || (!local && (named("LASTDB_RELAY_URL") || named("LASTDB_DEV_LOCAL_RELAY")))
    {
        return Err("Direct Sync cannot use a relay override".into());
    }
    super::origin::read_origin_for(environment)?;
    Ok(environment)
}

/// Whether a public link of a Direct Sync owner can be read here: its relay is the local relay
/// when one is named, else the cloud API of this process's environment, which has a read origin.
pub(crate) fn serves_link(relay: &str) -> bool {
    if let Some(local) = crate::cloud::local_relay() {
        return relay.trim_end_matches('/') == local;
    }
    let environment = Environment::from_env_or_prod();
    super::origin::read_origin_for(environment).is_ok()
        && crate::profile::endpoints::environment_for_cloud_api_url(relay) == Some(environment)
}

fn database_id(home: &Path) -> Result<String, String> {
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or("Direct Sync needs a home identity")?;
    Ok(crate::personal_identity::database_id(&seed))
}

pub(super) fn mark_seed(home: &Path, seed: &[u8; 32]) -> Result<(), String> {
    mark(home, &crate::personal_identity::database_id(seed))
}

pub(super) fn validate_connection(home: &Path, seed: &[u8; 32]) -> Result<String, String> {
    if crate::offline_home::read_home_identity_seed(home)?.is_some() {
        return connection(home);
    }
    let environment = require_environment()?;
    if let Some(relay) = crate::cloud::local_owner_relay() {
        return Ok(relay);
    }
    let creds = crate::cloud::load_saved_credentials(home)?
        .ok_or("connect this new home before using Direct Sync")?;
    let pair = fold_db::security::Ed25519KeyPair::from_secret_key(seed)
        .map_err(|_| "invalid direct R2 home identity")?;
    let account = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    let env = crate::profile::endpoints::environment_for_cloud_api_url(&creds.api_url);
    if env != Some(environment)
        || !creds.api_url.starts_with("https://")
        || !creds.connection.as_ref().is_some_and(|connection| {
            connection.environment == environment.as_str()
                && connection.account_id.as_str() == account
        })
    {
        return Err(format!("Direct Sync needs an enrolled {environment} owner"));
    }
    Ok(crate::profile::endpoints::cloud_api_url_for(environment).to_owned())
}

fn mark(home: &Path, database: &str) -> Result<(), String> {
    if !persist_new(
        &home.join(R2_MODE),
        &hex_lower(&rand::random::<[u8; 32]>()),
        &database,
    )? {
        return Err("direct R2 enrollment already exists".into());
    }
    Ok(())
}

/// Bind a newly verified staged restoration to R2 before its final rename.
///
/// # Errors
/// Refuses another owner, a missing recovery cursor, or an existing selection.
pub fn mark_restored_home(home: &Path) -> Result<(), String> {
    require_environment()?;
    let personal = database_id(home)?;
    if !home.join("direct-r2-progress.json").is_file() {
        return Err("restored direct R2 identity or progress missing".into());
    }
    mark(home, &personal)
}

/// The relay that admits the uploads of this enrolled home.
fn connection(home: &Path) -> Result<String, String> {
    let environment = require_environment()?;
    if let Some(relay) = crate::cloud::local_owner_relay() {
        return Ok(relay);
    }
    let creds = crate::cloud::load_verified_cloud_credentials(home)?
        .ok_or("connect this new home before using Direct Sync")?;
    if creds.env != environment
        || creds.connection.is_none()
        || creds.expected_account_id.is_none()
        || !creds.api_url.starts_with("https://")
    {
        return Err(format!("Direct Sync needs an enrolled {environment} owner"));
    }
    Ok(creds.api_url.to_owned())
}

/// Cloud API origin of an enrolled home. Used by the embedded supervisor.
#[cfg(feature = "embedded")]
pub(super) fn connection_url(host: &Host) -> Result<String, String> {
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    validate_connection(&host.home, &seed)
}

/// The files a home of Direct Sync keeps at its root for its default database.
const JOURNALS: [&str; 8] = [
    "direct-r2-progress.json",
    "direct-r2-genesis.json",
    "direct-r2-ready.json",
    "direct-r2-bundle.json",
    "direct-r2-metadata.json",
    "direct-r2-registration.json",
    "direct-r2-progress.json.navigation",
    "direct-r2-progress.json.tail",
];

fn present(path: &Path) -> bool {
    !matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// Whether the environment offers Direct Sync to this relay home, so that it moves. It holds
/// what the next start checks, so a home that writes the marker also starts. An embedded node
/// cannot restart in place and does not move.
pub(crate) fn move_offered(host: &Host) -> bool {
    !cfg!(any(feature = "embedded", target_os = "ios"))
        && !host.direct_r2
        && !present(&host.home.join(R2_MODE))
        && movable(host).is_ok()
}

fn movable(host: &Host) -> Result<(), String> {
    if crate::cloud::local_relay().is_some() {
        return Err("a home of a local relay does not move".into());
    }
    let home = host.home.as_path();
    // The app may hold the seed of an embedded home, which then has no identity file. The
    // daemon reads that file at its next start.
    if !cfg!(feature = "embedded") {
        connection(home)?;
    }
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    validate_connection(home, &seed)?;
    let dir = home.symlink_metadata().map_err(|_| "missing home")?;
    if !dir.is_dir() || dir.mode() & 0o077 != 0 || !home.is_absolute() {
        return Err("Direct Sync needs a private absolute home".into());
    }
    if crate::personal_identity::database_id(&seed) != host.owned.default_id()
        || JOURNALS.iter().any(|file| present(&home.join(file)))
    {
        return Err("this home cannot move to Direct Sync".into());
    }
    Ok(())
}

/// Write the transport marker of a relay home. This one atomic write is the move.
pub(crate) fn commit_move(host: &Host) -> Result<(), String> {
    movable(host)?;
    mark(&host.home, host.owned.default_id())
}

/// Mark a fresh enrolled DEV home for direct R2, or validate an existing mark.
///
/// Automatic daemon start and embedded open call this for unmarked homes.
/// Homes that already hold `databases/` or direct-R2 journals stay classic.
///
/// # Errors
/// Refuses an existing relay database or a different owner's transport marker.
pub fn select_home(home: &Path) -> Result<(), String> {
    connection(home)?;
    let dir = home.symlink_metadata().map_err(|_| "missing home")?;
    if !dir.is_dir() || dir.mode() & 0o077 != 0 || !home.is_absolute() {
        return Err("Direct Sync needs a private absolute home".into());
    }
    let database = database_id(home)?;
    let marker = crate::offline_home::read_private_named(
        &home.join(R2_MODE),
        128,
        "invalid R2 selection",
        "invalid R2 selection",
    )?;
    if let Some(raw) = marker {
        if serde_json::from_slice::<String>(&raw).ok().as_deref() != Some(database.as_str()) {
            return Err("direct R2 enrollment differs from this owner".into());
        }
    } else {
        for file in std::iter::once(DATABASES_DIR).chain(JOURNALS) {
            if present(&home.join(file)) {
                return Err("cannot convert an existing home to direct R2".into());
            }
        }
        mark(home, &database)?;
    }
    Ok(())
}

/// The databases of this enrolled home. No network: each connects in its own first turn.
///
/// # Errors
/// Refuses a home without its private default database or without a DEV connection.
pub(super) fn start_node(host: &Host) -> Result<DevSupervisor, String> {
    if !host.direct_r2 || database_id(&host.home)? != host.owned.default_id() {
        return Err("direct R2 requires the private default database".into());
    }
    service::prepare(host, &connection(&host.home)?, None)
}

/// Whether the storage holds the first snapshot of every database this node owns. The writes
/// that a first snapshot holds count as sent before it is up.
pub(crate) fn all_published(host: &Host) -> bool {
    let personal = host.owned.default_id();
    super::supervisor::owned_ids(host)
        .iter()
        .all(|id| super::paths::ready(&host.home, id, personal).is_file())
}

pub(in crate::log_sync) async fn flush(host: &Host) -> Result<(), String> {
    if super::auto::unenrolled(&host.home) {
        // Local writes are durable and remain queued until the owner enrolls.
        return Ok(());
    }
    let store = host
        .default_store()
        .map_err(|_| "direct R2 store unavailable")?;
    crate::log_sync::wake::wake_loop(host.owned.default_id());
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let status = store.db_ops().native_runtime().accepted_status();
            // Writes count as sent only once the first snapshot, which may hold them, is up.
            if status.acked == status.head
                && all_published(host)
                && matches!(host.home.join("direct-r2-bundle.json").symlink_metadata(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound)
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| "direct R2 changes remain durably queued".to_owned())
}
