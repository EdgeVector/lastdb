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

/// Fetch the signed release list and require this build's version on it.
/// A failure leaves an invite voucher unspent.
pub(crate) fn require_verified_release(home: &std::path::Path) -> Result<(), String> {
    let paths = state::Paths::new(home);
    let (cfg, _) = config::Config::load(&paths)?;
    let running = commands::running(&paths)?;
    let env = lastdb_node::profile::endpoints::Environment::for_upgrade()?;
    let list =
        fetch::load_list(&paths, env, &cfg.channel).map_err(|error| error.message().to_owned())?;
    if list
        .releases
        .iter()
        .any(|release| release.version == running.version)
    {
        Ok(())
    } else {
        Err("this build is not on the signed release list; the invite was not spent".into())
    }
}

pub(crate) use service_cmds::run_service;
pub(crate) use setup_service::ensure_service;
pub(crate) use status::status_line;
