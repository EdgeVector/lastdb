//! Inspect a fresh direct R2 restore without a second enrollment or any catch-up.
use crate::host::{self, Host};
use crate::log_sync::direct_r2::{require_environment, OwnerProgress};
use lastdb_api::{ReadReply, ReadRequest};
use std::path::Path;

fn check(home: &Path) -> Result<String, String> {
    let err = "expected an unconnected direct R2 restore";
    for name in [
        crate::cloud::CLOUD_CREDENTIALS_FILE,
        "direct-r2-ready.json",
        "direct-r2-genesis.json",
        "direct-r2-registration.json",
        "direct-r2-enrollment.json",
        "direct-r2-bundle.json",
    ] {
        if !matches!(home.join(name).symlink_metadata(), Err(e) if e.kind()==std::io::ErrorKind::NotFound)
        {
            return Err(err.into());
        }
    }
    let marker = crate::offline_home::read_private_named(&home.join(host::R2_MODE), 128, err, err)?
        .ok_or(err)?;
    let database = serde_json::from_slice::<String>(&marker).map_err(|_| err)?;
    let seed = crate::offline_home::read_home_identity_seed(home)?.ok_or(err)?;
    let cursor = home.join("direct-r2-progress.json");
    if database != crate::personal_identity::database_id(&seed)
        || !crate::offline_home::is_private_file(&cursor.symlink_metadata().map_err(|_| err)?)
        || OwnerProgress::load(&cursor)?.streams.is_empty()
    {
        return Err(err.into());
    }
    Ok(database)
}

fn owned_restored(node: &Host, personal: &str) -> bool {
    node.direct_r2
        && node.owned.default_id() == personal
        && node
            .owned
            .rows()
            .iter()
            .all(|row| matches!(row.read_key, crate::host::owned::ReadKey::Derived))
}

/// Run the same read implementation as the owner socket on a restored home.
///
/// # Errors
/// Rejects running, unmarked or connected homes and unsupported requests.
pub async fn read(home: &Path, request: ReadRequest) -> Result<ReadReply, String> {
    require_environment()?;
    if !home.is_absolute() || home.canonicalize().as_deref().ok() != Some(home) {
        return Err("restored reads need the absolute, canonical home".into());
    }
    check(home)?;
    let _lock = host::lock_home(home)?;
    let database = check(home)?;
    let node = Host::boot(home).await?;
    let result = if owned_restored(&node, &database) {
        super::app_api::restored(&node, request).await
    } else {
        Err("unexpected restored database".into())
    };
    node.shutdown_databases().await?;
    result
}
