//! Install and upgrade CLI wiring shares one exclusion-aware dependency installer.

use std::path::Path;

use super::{dependency_install, lifecycle, pin_app_env};
use crate::cli_defs::AppCommand;

pub(super) fn run(home: &Path, action: AppCommand) -> Result<(), String> {
    match action {
        AppCommand::Install {
            app_ids,
            from_checkout,
            source,
            exclude_app,
            accept_install,
            accept_publisher,
            inactive,
            json,
            ..
        } => {
            if let Some(dir) = from_checkout {
                pin_app_env(home, None)?;
                return super::checkout_install::install(
                    home,
                    &dir,
                    accept_install,
                    inactive,
                    json,
                );
            }
            pin_app_env(home, source.env.as_deref())?;
            let accept = (accept_install, accept_publisher.as_deref(), json);
            dependency_install::install_command(
                home,
                accept,
                inactive,
                &app_ids,
                &source,
                &exclude_app,
            )
        }
        AppCommand::Upgrade {
            app_ids,
            all,
            exclude_app,
            accept_publisher,
            source,
            json,
            ..
        } => {
            pin_app_env(home, source.env.as_deref())?;
            let consent = dependency_install::Consent {
                // An installed app upgrades on its own; only a first install
                // or a held release takes --accept-install (`app install`).
                install: false,
                publisher: accept_publisher.as_deref(),
                json,
                report: true,
                excluded: &exclude_app,
            };
            lifecycle::upgrade_apps(home, all, consent, &app_ids, &source)
        }
        _ => unreachable!("only install and upgrade are dispatched here"),
    }
}
