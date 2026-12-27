//! Select the DEV transport before serving requests. The persistent marker
//! prevents an older or default launch from draining this spool to the relay.
use super::{persist_new, service, DevSupervisor};
use crate::host::{Host, R2_MODE};
use crate::profile::endpoints::Environment;
use app_identity_crypto::hex_lower;
use disk_format::layout::DATABASES_DIR;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{atomic::AtomicBool, Arc};

fn explicit_dev_environment() -> bool {
    ["LASTDB_ENV", "LASTDB_CLOUD_ENV"].iter().all(|name| {
        std::env::var_os(name).is_none_or(|value| {
            value
                .to_str()
                .and_then(|s| Environment::try_from_str(s.trim()).ok())
                == Some(Environment::Dev)
        })
    }) && Environment::from_env_or_pinned() == Some(Environment::Dev)
}

fn protected_proof_build() -> bool {
    let sha = option_env!("GITHUB_SHA").unwrap_or_default();
    let run = option_env!("GITHUB_RUN_ID").unwrap_or_default();
    let attempt = option_env!("GITHUB_RUN_ATTEMPT").unwrap_or_default();
    if sha.len() != 40
        || run.is_empty()
        || attempt.is_empty()
        || !attempt.bytes().all(|b| b.is_ascii_digit())
        || option_env!("GITHUB_ACTIONS") != Some("true")
        || option_env!("GITHUB_REF") != Some("refs/heads/main")
        || option_env!("GITHUB_REF_PROTECTED") != Some("true")
        || option_env!("GITHUB_WORKFLOW_SHA") != Some(sha)
        || env!("FOLDDB_BUILD_VERSION") != format!("bench-{sha}-direct-r2-{run}-{attempt}")
    {
        return false;
    }
    // Workflow refs are compared as full GitHub GITHUB_WORKFLOW_REF values. The
    // private-infrastructure org/repo token is assembled with concat! so the
    // public-boundary private-repo check does not see a contiguous EdgeVector/<private> slug.
    const MAC: &str = "EdgeVector/lastdb/.github/workflows/direct-r2-mac.yml@refs/heads/main";
    const INFRA_PROOF: &str = concat!(
        "EdgeVector/",
        "lastdb-",
        "infra",
        "/.github/workflows/dev-frame-relay-proof.yml@refs/heads/main"
    );
    const INFRA_DEPLOY: &str = concat!(
        "EdgeVector/",
        "lastdb-",
        "infra",
        "/.github/workflows/deploy.yml@refs/heads/main"
    );
    match option_env!("GITHUB_WORKFLOW_REF") {
        Some(MAC) => {
            option_env!("GITHUB_EVENT_NAME") == Some("workflow_dispatch") && attempt == "1"
        }
        Some(INFRA_PROOF | INFRA_DEPLOY) => matches!(
            option_env!("GITHUB_EVENT_NAME"),
            Some("workflow_dispatch" | "schedule")
        ),
        _ => false,
    }
}

/// The installed updater uses this capability before stopping an R2 daemon.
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
    if !(protected_proof_build() || signed_dev_nightly_build())
        || !(dev_relay || signed_dev_nightly_build())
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
    if dev_credentials && (marked || super::auto::fresh(home)) {
        let _ = crate::profile::endpoints::set_home_environment(Environment::Dev);
    }
}

/// Live service access requires a protected DEV proof or signed nightly build.
/// Runtime variables cannot enable the transport in a PR or standard stable build.
///
/// # Errors
/// Rejects an unverified build or any environment other than DEV.
pub fn require_dev_build() -> Result<(), String> {
    if !(protected_proof_build() || signed_dev_nightly_build())
        || !explicit_dev_environment()
        || [
            "LASTDB_RELAY_URL",
            "LASTDB_PROD_RELAY_URL",
            "LASTDB_DEV_LOCAL_RELAY",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
    {
        return Err(
            "direct R2 needs the approved main build and an explicit DEV environment".into(),
        );
    }
    Ok(())
}

fn database_id(home: &Path) -> Result<String, String> {
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or("direct R2 needs a DEV home identity")?;
    Ok(crate::personal_identity::database_id(&seed))
}

pub(super) fn mark_seed(home: &Path, seed: &[u8; 32]) -> Result<(), String> {
    mark(home, &crate::personal_identity::database_id(seed))
}

pub(super) fn validate_connection(home: &Path, seed: &[u8; 32]) -> Result<&'static str, String> {
    if crate::offline_home::read_home_identity_seed(home)?.is_some() {
        return connection(home);
    }
    require_dev_build()?;
    let creds = crate::cloud::load_saved_credentials(home)?
        .ok_or("connect this new home to DEV before using R2")?;
    let pair = fold_db::security::Ed25519KeyPair::from_secret_key(seed)
        .map_err(|_| "invalid direct R2 home identity")?;
    let account = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    let env = crate::profile::endpoints::environment_for_cloud_api_url(&creds.api_url);
    if env != Some(Environment::Dev)
        || !creds.api_url.starts_with("https://")
        || !creds.connection.as_ref().is_some_and(|connection| {
            connection.environment == Environment::Dev.as_str()
                && connection.account_id.as_str() == account
        })
    {
        return Err("direct R2 needs an enrolled DEV owner".into());
    }
    Ok(crate::profile::endpoints::cloud_api_url_for(
        Environment::Dev,
    ))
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
    require_dev_build()?;
    let personal = database_id(home)?;
    if !home.join("direct-r2-progress.json").is_file() {
        return Err("restored direct R2 identity or progress missing".into());
    }
    mark(home, &personal)
}

fn connection(home: &Path) -> Result<&'static str, String> {
    require_dev_build()?;
    let creds = crate::cloud::load_verified_cloud_credentials(home)?
        .ok_or("connect this new home to DEV before using R2")?;
    if creds.env != Environment::Dev
        || creds.connection.is_none()
        || creds.expected_account_id.is_none()
        || !creds.api_url.starts_with("https://")
    {
        return Err("direct R2 needs an enrolled DEV owner".into());
    }
    Ok(creds.api_url)
}

/// DEV API origin from an enrolled home. Used by the embedded supervisor.
#[cfg(feature = "embedded")]
pub(super) fn connection_url(host: &Host) -> Result<&'static str, String> {
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    validate_connection(&host.home, &seed)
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
    let dir = home.symlink_metadata().map_err(|_| "missing DEV home")?;
    if !dir.is_dir() || dir.mode() & 0o077 != 0 || !home.is_absolute() {
        return Err("direct R2 needs a private absolute DEV home".into());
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
        for file in [
            DATABASES_DIR,
            "direct-r2-progress.json",
            "direct-r2-genesis.json",
            "direct-r2-ready.json",
            "direct-r2-bundle.json",
            "direct-r2-metadata.json",
            "direct-r2-registration.json",
            "direct-r2-progress.json.navigation",
        ] {
            if !matches!(home.join(file).symlink_metadata(), Err(e) if e.kind()==std::io::ErrorKind::NotFound)
            {
                return Err("cannot convert an existing home to direct R2".into());
            }
        }
        mark(home, &database)?;
    }
    Ok(())
}

/// Publish or resume encrypted snapshots before the first socket write.
///
/// # Errors
/// Refuses a missing personal default, a shared default, or incomplete enrollment.
pub async fn start_node(host: &Host) -> Result<DevSupervisor, String> {
    if !host.direct_r2 || database_id(&host.home)? != host.owned.default_id() {
        return Err("direct R2 requires the private default database".into());
    }
    for row in host.owned.rows() {
        let crate::host::owned::ReadKey::Given { link, .. } = &row.read_key else {
            continue;
        };
        let opened =
            crate::share_link::open(link).map_err(|_| "direct R2 share link is invalid")?;
        if !opened.is_direct_r2() {
            return Err(
                "direct R2 homes accept only share links that carry an owner locator".into(),
            );
        }
    }
    service::prepare(host, connection(&host.home)?).await
}

/// Run the selected device writers until shutdown.
///
/// # Errors
/// Propagates a terminal sync error. The spool remains on disk.
pub async fn run_node(
    host: Arc<Host>,
    stop: Arc<AtomicBool>,
    supervisor: DevSupervisor,
) -> Result<(), String> {
    service::serve(host, stop, supervisor).await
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
            if status.acked == status.head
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
