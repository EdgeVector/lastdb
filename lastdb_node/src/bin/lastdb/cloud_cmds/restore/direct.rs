//! Phrase-only recovery. Cloud device enrollment is a separate explicit operation.

use std::path::Path;

use lastdb_api::cli::cloud::CloudRestoreJson;
use lastdb_node::cloud::{load_verified_cloud_credentials, seed_from_phrase};
use lastdb_node::log_sync::direct_r2::{
    mark_restored_home, read_origin, require_environment, restore_dev_owner,
};
use lastdb_node::profile::endpoints::Environment;
use zeroize::Zeroizing;

use super::super::setup::account_from_seed_bytes;
use super::{
    peak_memory_bytes, print_backup, read_stdin_secret, signed_restore_worker, BackupRestoreArgs,
    FreshHome, StagedHome,
};

pub(super) fn run(source: Option<&Path>, args: &BackupRestoreArgs) -> Result<(), String> {
    if args.sync_mode.as_deref() != Some("r2") || args.env.is_none() {
        return Err(REFUSED.into());
    }
    run_with_phrase(source, args, None)
}

const REFUSED: &str = "Direct Sync restore requires --env with no database or relay override";

/// The environment the command line or the source home names.
fn named(source: Option<&Path>, args: &BackupRestoreArgs) -> Result<Option<Environment>, String> {
    if let Some(env) = args.env.as_deref() {
        return Environment::try_from_str(env)
            .map(Some)
            .map_err(|_| REFUSED.to_owned());
    }
    Ok(source.and_then(|home| {
        lastdb_node::cloud::saved_cloud_environment(home)
            .ok()
            .flatten()
    }))
}

/// Restore automatically when this account has a direct-R2 inventory.
/// Returns the phrase when the account belongs to the classic relay.
pub(super) fn automatic(
    source: Option<&Path>,
    args: &BackupRestoreArgs,
    phrase: &str,
) -> Result<bool, String> {
    use lastdb_node::log_sync::direct_r2::auto;
    if args.relay_url.is_some() || !args.databases.is_empty() {
        return Ok(false);
    }
    let destination = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    let environment = if let Some(environment) = named(source, args)? {
        environment
    } else {
        // A signed DEV-only build selects DEV; every other build restores from PROD.
        auto::prepare_restore_environment(&destination, false);
        match Environment::from_env_or_pinned() {
            Some(environment) => environment,
            // Nothing is selected, and this build's PROD offers no Direct Sync.
            None if read_origin().is_err() => return Ok(false),
            None => Environment::Prod,
        }
    };
    lastdb_node::profile::endpoints::set_home_environment(environment);
    if require_environment() != Ok(environment) {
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
    if (phrase.is_none() && (args.sync_mode.as_deref() != Some("r2") || args.env.is_none()))
        || args.relay_url.is_some()
        || !args.databases.is_empty()
    {
        return Err(REFUSED.into());
    }
    if let Some(environment) = named(source, args)? {
        if !lastdb_node::profile::endpoints::set_home_environment(environment) {
            return Err("Direct Sync restore conflicts with the selected environment".into());
        }
    }
    let environment = require_environment()?;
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
            .ok_or("the specified source home has no cloud credentials")?;
        if creds.env != environment
            || creds.expected_account_id.as_deref() != Some(account.as_str())
        {
            return Err("the source home does not match the recovered account".into());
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
            "Next: start LastDB ('lastdb {flag}setup') and run 'lastdb {flag}cloud connect --env {environment}' to resume Direct Sync."
        );
    }
    Ok(())
}
