//! Phrase-only recovery. Cloud device enrollment is a separate explicit operation.

use std::path::Path;

use lastdb_api::cli::cloud::CloudRestoreJson;
use lastdb_node::cloud::{load_verified_cloud_credentials, seed_from_phrase};
use lastdb_node::log_sync::direct_r2::{
    auto, mark_restored_home, require_environment, restore_dev_owner,
};
use lastdb_node::profile::endpoints::{set_home_environment, Environment};
use zeroize::Zeroizing;

use super::super::setup::account_from_seed_bytes;
use super::super::{print_backup, read_stdin_secret, BackupRestoreArgs};
use super::{
    peak_memory_bytes, signed_restore_worker, FreshHome, StagedHome,
};

/// The environment the command line or the source home names.
fn named(source: Option<&Path>, args: &BackupRestoreArgs) -> Result<Option<Environment>, String> {
    if let Some(env) = args.env.as_deref() {
        return Environment::try_from_str(env)
            .map(Some)
            .map_err(|_| "restore environment must be dev or prod".to_owned());
    }
    Ok(source.and_then(|home| {
        lastdb_node::cloud::saved_cloud_environment(home)
            .ok()
            .flatten()
    }))
}

/// Restore every database this owner made into a new home from the recovery phrase. `source` is
/// the home named by `--data-dir`, if any. It only names the environment and the account.
pub(in super::super) fn run(source: Option<&Path>, args: BackupRestoreArgs) -> Result<(), String> {
    let destination = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    if let Some(environment) = named(source, &args)? {
        if !set_home_environment(environment) {
            return Err("the restore conflicts with the selected environment".into());
        }
    } else {
        // A signed DEV-only build selects DEV; every other build restores from PROD.
        auto::prepare_restore_environment(&destination, false);
    }
    let environment = require_environment()?;
    let parent = destination.parent().ok_or("missing recovery parent")?;
    FreshHome::preflight_empty(&destination)?;
    let phrase = read_stdin_secret(4096, "recovery phrase")?;
    let seed = Zeroizing::new(seed_from_phrase(&phrase)?);
    let (_, account) = account_from_seed_bytes(seed.as_ref())?;
    if let Some(home) = source {
        let creds = load_verified_cloud_credentials(home)?
            .ok_or("the specified source home has no cloud credentials")?;
        if creds.env != environment
            || creds.expected_account_id.as_deref() != Some(account.as_str())
        {
            return Err("the source home does not match the recovered account".into());
        }
    }
    let databases = signed_restore_worker(|| async {
        let staged = StagedHome::create(parent, &seed)?;
        let _lock = lastdb_node::host::lock_home(&staged.path)?;
        let (_restored, databases) = restore_dev_owner(&staged.path, &seed, account).await?;
        mark_restored_home(&staged.path)?;
        staged.publish(&destination)?;
        Ok(databases)
    })?;
    let count = databases.len();
    print_backup(
        &CloudRestoreJson {
            databases,
            peak_memory_bytes: peak_memory_bytes(),
            destination: destination.to_string_lossy().into_owned(),
        },
        args.json,
    )?;
    if !args.json {
        let default_home = lastdb_node::host::resolve_home(None).ok();
        let same_as_default = default_home.as_deref().is_some_and(|def| {
            def == destination
                || std::fs::canonicalize(def).ok() == std::fs::canonicalize(&destination).ok()
        });
        let flag = if same_as_default {
            String::new()
        } else {
            format!("--data-dir {} ", destination.display())
        };
        println!("Restored {count} owned {environment} database(s).");
        println!(
            "Next: start LastDB ('lastdb {flag}setup') and run 'lastdb {flag}cloud connect --env {environment}' to resume cloud sync."
        );
        println!("Databases that others shared with you come back through their share links.");
    }
    Ok(())
}
