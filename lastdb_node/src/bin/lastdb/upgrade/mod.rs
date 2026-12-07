//! `lastdb upgrade` and `lastdb service`: LastDB updates itself. The formats and the
//! exit codes are `docs/designs/node-self-update.md`; the steps are section 8 of the
//! design. This module owns "switch this host safely". The release pipeline owns
//! "is this build good", and the daemon owns "can this build open this home".

mod apps;
mod args;
mod auto;
mod checks;
mod commands;
mod config;
mod daemon;
mod fetch;
mod invite_release;
mod list;
mod procs;
mod select;
mod service;
mod service_cmds;
mod service_jobfile;
mod setup_service;
mod stage;
mod state;
mod status;
mod switch;
mod switch_post;
mod switch_pre;
mod switch_rollback;

pub(crate) use args::{ServiceCommand, UpgradeArgs};
pub(crate) use commands::run_upgrade;
pub(crate) use invite_release::{signed_stable_releases, SignedInstall};

/// Fetch the signed release list and require this executing binary and `current/release.json`
/// to match an active entry on it. A failure leaves an invite voucher unspent.
pub(crate) fn require_verified_release(
    home: &std::path::Path,
    env: lastdb_node::profile::endpoints::Environment,
) -> Result<(), String> {
    const REFUSED: &str = "this build is not on the signed release list; the invite was not spent";
    let paths = state::Paths::new(home);
    let (cfg, _) = config::Config::load(&paths)?;
    let running = commands::running(&paths)?;
    if lastdb_node::version::build_version() != running.version {
        return Err(
            "the running CLI binary version does not match current/; the invite was not spent"
                .into(),
        );
    }
    let Some(installed) = &running.release else {
        return Err("current/ has no verified release.json; the invite was not spent".into());
    };
    let list =
        fetch::load_list(&paths, env, &cfg.channel).map_err(|error| error.message().to_owned())?;
    let Some(listed) = list
        .releases
        .iter()
        .find(|release| release.version == running.version && release.active())
    else {
        return Err(REFUSED.into());
    };
    if !same_release_artifacts(installed, listed) {
        return Err(
            "current/release.json does not match the signed release list; the invite was not spent"
                .into(),
        );
    }
    let current_dir = paths.program(&running.version);
    checks::check_binaries(&current_dir, listed).map_err(|error| error.message().to_owned())?;
    verify_current_exe(listed)
}

fn same_release_artifacts(installed: &list::Release, listed: &list::Release) -> bool {
    installed.version == listed.version
        && installed.source_git_oid == listed.source_git_oid
        && installed.archive_sha256 == listed.archive_sha256
        && installed.archive_bytes == listed.archive_bytes
        && installed.signing == listed.signing
        && installed.binaries == listed.binaries
}

fn verify_current_exe(listed: &list::Release) -> Result<(), String> {
    let Some(expected) = listed.binaries.iter().find(|bin| bin.name == "lastdb") else {
        return Err("the signed release entry names no lastdb binary".into());
    };
    let exe = std::env::current_exe()
        .map_err(|err| format!("cannot locate the running lastdb binary: {err}"))?;
    let meta = std::fs::metadata(&exe)
        .map_err(|err| format!("cannot stat the running lastdb binary: {err}"))?;
    if !meta.is_file() || meta.len() != expected.size {
        return Err(
            "the running lastdb binary size does not match the signed release; the invite was not spent"
                .into(),
        );
    }
    if checks::sha256_file(&exe)? != expected.sha256 {
        return Err(
            "the running lastdb binary digest does not match the signed release; the invite was not spent"
                .into(),
        );
    }
    Ok(())
}

pub(crate) use service_cmds::run_service;
pub(crate) use setup_service::ensure_service;
pub(crate) use status::status_line;
