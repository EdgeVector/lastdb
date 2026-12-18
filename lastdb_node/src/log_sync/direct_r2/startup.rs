//! Select the DEV transport before serving requests. The persistent marker
//! prevents an older or default launch from draining this spool to the relay.
use super::{persist_new, service, DevDriver};
use crate::host::{Host, R2_MODE};
use crate::profile::endpoints::Environment;
use app_identity_crypto::hex_lower;
use disk_format::layout::DATABASES_DIR;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{atomic::AtomicBool, Arc};

/// Live service access is compiled only into the protected DEV build.
/// A PR build cannot turn on this transport using runtime environment variables.
///
/// # Errors
/// Rejects an unverified build or any environment other than explicit DEV.
pub fn require_dev_build() -> Result<(), String> {
    let sha = option_env!("GITHUB_SHA").unwrap_or_default();
    let run = option_env!("GITHUB_RUN_ID").unwrap_or_default();
    let attempt = option_env!("GITHUB_RUN_ATTEMPT").unwrap_or_default();
    if sha.len() != 40
        || run.is_empty()
        || attempt != "1"
        || option_env!("GITHUB_ACTIONS") != Some("true")
        || option_env!("GITHUB_EVENT_NAME") != Some("workflow_dispatch")
        || option_env!("GITHUB_REF") != Some("refs/heads/main")
        || option_env!("GITHUB_REF_PROTECTED") != Some("true")
        || option_env!("GITHUB_WORKFLOW_SHA") != Some(sha)
        || option_env!("GITHUB_WORKFLOW_REF")
            != Some("EdgeVector/lastdb/.github/workflows/direct-r2-mac.yml@refs/heads/main")
        || env!("FOLDDB_BUILD_VERSION") != format!("bench-{sha}-direct-r2-{run}-{attempt}")
        || std::env::var("LASTDB_ENV").as_deref() != Ok("dev")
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

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Enrollment {
    signer: String,
    owner_locator: String,
    database: String,
}

// The operator can admit the exact device without reading its signing seed.
// Keep even the opaque locator out of logs, arguments and shell history.
fn enrollment(home: &Path, database: &str) -> Result<(), String> {
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or("direct R2 needs a DEV home identity")?;
    let key = app_identity_crypto::SigningKey::from_bytes(&seed);
    let scope = Enrollment {
        signer: hex_lower(&key.verifying_key().to_bytes()),
        owner_locator: relay_protocol::r2_sync::owner_locator(&seed),
        database: database.to_owned(),
    };
    let path = home.join("direct-r2-enrollment.json");
    let error = "invalid direct R2 enrollment file";
    if !persist_new(&path, &hex_lower(&rand::random::<[u8; 32]>()), &scope)? {
        let raw =
            crate::offline_home::read_private_named(&path, 512, error, error)?.ok_or(error)?;
        if serde_json::from_slice::<Enrollment>(&raw).map_err(|_| error)? != scope {
            return Err(error.into());
        }
    }
    Ok(())
}

/// Bind a newly verified staged restoration to R2 before its final rename.
///
/// # Errors
/// Refuses another owner, a missing recovery cursor, or an existing selection.
pub fn mark_restored_home(home: &Path, database: &str) -> Result<(), String> {
    require_dev_build()?;
    if database_id(home)? != database || !home.join("direct-r2-progress.json").is_file() {
        return Err("restored direct R2 identity or progress missing".into());
    }
    mark(home, database)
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

fn bucket() -> Result<String, String> {
    let account = std::env::var("LASTDB_DIRECT_R2_CF_ACCOUNT")
        .map_err(|_| "missing DEV R2 provider account identifier")?;
    if account.len() != 32
        || !account
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err("invalid DEV R2 provider account identifier".into());
    }
    Ok(format!(
        "https://{account}.r2.cloudflarestorage.com/lastdb-direct-sync-dev"
    ))
}

/// Called only with the daemon's exclusive home lock, before database boot.
///
/// # Errors
/// Refuses an existing relay database or a different owner's transport marker.
pub fn select_home(home: &Path) -> Result<(), String> {
    connection(home)?;
    bucket()?;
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
    enrollment(home, &database)
}

/// Publish or resume the initial encrypted snapshot before the first socket write.
///
/// # Errors
/// Refuses multiple databases, a shared database, or an incomplete enrollment.
pub async fn start_node(host: &Host) -> Result<DevDriver, String> {
    if !host.direct_r2
        || host.owned.rows().len() != 1
        || database_id(&host.home)? != host.owned.default_id()
    {
        return Err("direct R2 requires one private default database".into());
    }
    service::prepare(host, connection(&host.home)?, &bucket()?).await
}

/// Run the selected device writer until shutdown.
///
/// # Errors
/// Propagates a terminal sync error. The spool remains on disk.
pub async fn run_node(
    host: Arc<Host>,
    stop: Arc<AtomicBool>,
    driver: DevDriver,
) -> Result<(), String> {
    service::serve(host, stop, driver).await
}

pub(in crate::log_sync) async fn flush(host: &Host) -> Result<(), String> {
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
