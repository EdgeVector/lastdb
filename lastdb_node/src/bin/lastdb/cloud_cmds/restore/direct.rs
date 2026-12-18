//! Phrase-only recovery. Cloud device enrollment is a separate explicit operation.

use std::path::Path;

use lastdb_api::cli::cloud::CloudRestoreJson;
use lastdb_node::cloud::{load_verified_cloud_credentials, seed_from_phrase};
use lastdb_node::log_sync::direct_r2::{mark_restored_home, require_dev_build, restore_dev_owner};
use lastdb_node::profile::endpoints::Environment;
use zeroize::Zeroizing;

use super::super::setup::account_from_seed_bytes;
use super::{
    peak_memory_bytes, print_backup, read_stdin_secret, signed_restore_worker, BackupRestoreArgs,
    FreshHome, StagedHome,
};

pub(super) fn run(source: Option<&Path>, args: &BackupRestoreArgs) -> Result<(), String> {
    if args.sync_mode.as_deref() != Some("r2")
        || args.env.as_deref() != Some("dev")
        || args.relay_url.is_some()
        || !args.databases.is_empty()
        || std::env::var_os("LASTDB_RELAY_URL").is_some()
        || std::env::var_os("LASTDB_DEV_LOCAL_RELAY").is_some()
        || std::env::var_os("LASTDB_PROD_RELAY_URL").is_some()
        || ["LASTDB_ENV", "LASTDB_CLOUD_ENV"]
            .iter()
            .any(|name| std::env::var_os(name).is_some_and(|value| value != "dev"))
    {
        return Err(
            "direct R2 restore requires --env dev with no database or relay override".into(),
        );
    }
    if !lastdb_node::profile::endpoints::set_home_environment(Environment::Dev) {
        return Err("direct R2 restore conflicts with the selected environment".into());
    }
    require_dev_build()?;
    let destination = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    let parent = destination.parent().ok_or("missing recovery parent")?;
    FreshHome::preflight_empty(&destination)?;
    let phrase = read_stdin_secret(4096, "recovery phrase")?;
    let seed = Zeroizing::new(seed_from_phrase(&phrase)?);
    let (_, account) = account_from_seed_bytes(seed.as_ref())?;
    if let Some(home) = source {
        let creds = load_verified_cloud_credentials(home)?
            .ok_or("the specified source home has no DEV credentials")?;
        if creds.env != Environment::Dev
            || creds.expected_account_id.as_deref() != Some(account.as_str())
        {
            return Err("the source home does not match the recovered DEV account".into());
        }
    }
    let report = signed_restore_worker(|| async {
        let staged = StagedHome::create(parent, &seed)?;
        let _lock = lastdb_node::host::lock_home(&staged.path)?;
        let (restored, report) = restore_dev_owner(&staged.path, &seed, account).await?;
        restored
            .base
            .progress
            .persist(&staged.path.join("direct-r2-progress.json"))?;
        mark_restored_home(&staged.path, &report.database)?;
        staged.publish(&destination)?;
        Ok(report)
    })?;
    print_backup(
        &CloudRestoreJson {
            databases: vec![report],
            peak_memory_bytes: peak_memory_bytes(),
            destination: destination.to_string_lossy().into_owned(),
        },
        args.json,
    )?;
    if !args.json {
        println!("Restored the private DEV database. Use cloud connect --env dev on the recovered home before starting direct R2 sync.");
    }
    Ok(())
}
