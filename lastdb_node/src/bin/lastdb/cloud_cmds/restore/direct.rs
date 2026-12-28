//! Phrase-only recovery. Cloud device enrollment is a separate explicit operation.

use std::path::Path;

use lastdb_api::cli::cloud::CloudRestoreJson;
use lastdb_node::cloud::{load_verified_cloud_credentials, seed_from_phrase};
use lastdb_node::log_sync::direct_r2::{mark_restored_home, require_environment, restore_dev_owner};
use lastdb_node::profile::endpoints::Environment;
use zeroize::Zeroizing;

use super::super::setup::account_from_seed_bytes;
use super::{
    peak_memory_bytes, print_backup, read_stdin_secret, signed_restore_worker, BackupRestoreArgs,
    FreshHome, StagedHome,
};

pub(super) fn run(source: Option<&Path>, args: &BackupRestoreArgs) -> Result<(), String> {
    if args.sync_mode.as_deref() != Some("r2") || args.env.as_deref() != Some("dev") {
        return Err(
            "direct R2 restore requires --env dev with no database or relay override".into(),
        );
    }
    run_with_phrase(source, args, None)
}

/// Restore automatically when this DEV account has a direct-R2 inventory.
/// Returns the phrase when the account belongs to the classic relay.
pub(super) fn automatic(
    source: Option<&Path>,
    args: &BackupRestoreArgs,
    phrase: &str,
) -> Result<bool, String> {
    use lastdb_node::log_sync::direct_r2::{auto, require_environment};
    if args.relay_url.is_some()
        || !args.databases.is_empty()
        || args
            .env
            .as_deref()
            .is_some_and(|env| Environment::try_from_str(env).ok() != Some(Environment::Dev))
    {
        return Ok(false);
    }
    let destination = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    if let Some(home) = source {
        if args.env.is_none()
            && lastdb_node::cloud::saved_cloud_environment(home).ok().flatten()
                == Some(Environment::Prod)
        {
            return Ok(false);
        }
    }
    auto::prepare_restore_environment(&destination, args.env.as_deref() == Some("dev"));
    if require_environment() != Ok(Environment::Dev) {
        return Ok(false);
    }
    FreshHome::preflight_empty(&destination)?;
    let seed = Zeroizing::new(seed_from_phrase(phrase)?);
    let found = signed_restore_worker(|| async { auto::has_restore_inventory(&seed).await })?;
    if !found {
        return Ok(false);
    }
    run_with_phrase(source, args, Some(Zeroizing::new(phrase.to_owned())))?;
    Ok(true)
}

fn run_with_phrase(
    source: Option<&Path>,
    args: &BackupRestoreArgs,
    phrase: Option<Zeroizing<String>>,
) -> Result<(), String> {
    if (phrase.is_none()
        && (args.sync_mode.as_deref() != Some("r2") || args.env.as_deref() != Some("dev")))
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
    require_environment()?;
    let destination = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    let parent = destination.parent().ok_or("missing recovery parent")?;
    FreshHome::preflight_empty(&destination)?;
    let phrase = match phrase {
        Some(phrase) => phrase,
        None => read_stdin_secret(4096, "recovery phrase")?,
    };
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
    let reports = signed_restore_worker(|| async {
        let staged = StagedHome::create(parent, &seed)?;
        let _lock = lastdb_node::host::lock_home(&staged.path)?;
        let (_restored, reports) = restore_dev_owner(&staged.path, &seed, account).await?;
        mark_restored_home(&staged.path)?;
        staged.publish(&destination)?;
        Ok(reports)
    })?;
    let count = reports.len();
    print_backup(
        &CloudRestoreJson {
            databases: reports,
            peak_memory_bytes: peak_memory_bytes(),
            destination: destination.to_string_lossy().into_owned(),
        },
        args.json,
    )?;
    if !args.json {
        println!(
            "Restored {count} owned DEV database(s). Use cloud connect --env dev on the recovered home before starting direct R2 sync."
        );
    }
    Ok(())
}
