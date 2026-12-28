//! CLI side of the anonymous usage counts: which command a failure belongs to and
//! how coarse an error class is. Only these fixed words leave the machine; the
//! error text never does.

use super::cli_defs::{
    AdminBackupCommand, AdminCommand, AppCommand, AppSkillsCommand, BackupCommand,
    CloudAccountCommand, CloudCommand, CloudPaymentCommand, Command,
};
use super::pair_cmds::PairCommand;
use lastdb_node::profile::endpoints::Environment;
use std::path::Path;
use usage_events::PropValue;

/// Tell the usage sender which Cloud environment the command was asked to use, so events
/// sent before the home holds credentials (`cloud_signup_started`) go to that environment.
pub(crate) fn hint_environment(home: Option<&Path>, cmd: Option<&Command>) {
    let flag = match cmd {
        Some(Command::Cloud(CloudCommand::Backup(BackupCommand::Connect(a)))) => {
            a.dev.then_some("dev").or(a.env.as_deref())
        }
        Some(Command::Cloud(CloudCommand::Backup(BackupCommand::Restore(a)))) => a.env.as_deref(),
        Some(Command::Admin(AdminCommand::Backup(AdminBackupCommand::Init(a)))) => {
            Some(a.env.as_str())
        }
        Some(Command::Admin(AdminCommand::Backup(AdminBackupCommand::RecoverCredentialsHome(
            a,
        )))) => Some(a.env.as_str()),
        Some(Command::App(app)) => match app {
            AppCommand::List { source, .. }
            | AppCommand::Install { source, .. }
            | AppCommand::Upgrade { source, .. }
            | AppCommand::Skills {
                action: AppSkillsCommand::Catalog { source, .. },
            } => source.env.as_deref(),
            AppCommand::Search(a) => a.registry.env.as_deref(),
            AppCommand::Recommend(a) => a.registry.env.as_deref(),
            AppCommand::Review(a) => a.registry.env.as_deref(),
            AppCommand::Show(a) => a.env.as_deref(),
            AppCommand::Publish(a) => a.env.as_deref(),
            AppCommand::Withdraw(a) => a.env.as_deref(),
            AppCommand::Revoke(a) => a.env.as_deref(),
            AppCommand::RotateKey(a) => a.env.as_deref(),
            _ => None,
        },
        Some(Command::Setup(a)) => a.source.env.as_deref(),
        _ => None,
    };
    if let Some(env) = flag.and_then(|f| Environment::try_from_str(f).ok()) {
        lastdb_node::usage::hint_environment(env);
    } else if let Some(home) = home {
        if let Ok(Some(creds)) = lastdb_node::cloud::load_verified_cloud_credentials(home) {
            lastdb_node::usage::hint_environment(creds.env);
        }
    }
}

/// A restore may use the default home for credentials but write a throwaway
/// destination. Do not count that operation against the caller.
pub(crate) fn counted_target(cmd: Option<&Command>) -> bool {
    let target = match cmd {
        Some(Command::Cloud(CloudCommand::Backup(BackupCommand::Restore(a)))) => {
            if a.relay_url.is_some() {
                return false;
            }
            &a.into
        }
        Some(Command::Admin(AdminCommand::Backup(AdminBackupCommand::Init(a)))) => &a.into,
        Some(Command::Admin(AdminCommand::Backup(AdminBackupCommand::RecoverCredentialsHome(
            a,
        )))) => &a.into,
        _ => return true,
    };
    lastdb_node::usage::resolve(target).enabled
}

/// The fixed command word for `command_failed`.
pub(crate) fn command_word(cmd: Option<&Command>) -> &'static str {
    match cmd {
        Some(Command::Setup(_)) => "setup",
        Some(Command::Dev { .. } | Command::DevRelay { .. }) => "dev",
        Some(Command::App(_)) => "app",
        Some(Command::Cloud(CloudCommand::Backup(_)) | Command::Admin(AdminCommand::Backup(_))) => {
            "backup"
        }
        Some(Command::Cloud(_)) => "cloud",
        Some(Command::Upgrade(_) | Command::Service(_)) => "upgrade",
        Some(Command::Home { .. }) => "home",
        Some(Command::Pair(_)) => "pair",
        _ => "other",
    }
}

/// A coarse error class from the error text. The text itself is dropped.
pub(crate) fn error_code(text: &str) -> &'static str {
    let t = text.to_ascii_lowercase();
    let has = |words: &[&str]| words.iter().any(|w| t.contains(w));
    if has(&["payment", "subscription", "402"]) {
        "payment"
    } else if has(&[
        "unauthorized",
        "401",
        "sign in",
        "signed in",
        "credential",
        "not enrolled",
    ]) {
        "auth"
    } else if has(&["permission", "denied", "forbidden", "403"]) {
        "permission"
    } else if has(&["not found", "404", "no such", "unknown app"]) {
        "not_found"
    } else if has(&["already", "conflict", "409"]) {
        "conflict"
    } else if has(&[
        "connect",
        "timed out",
        "timeout",
        "dns",
        "network",
        "unreachable",
        "tls",
    ]) {
        "network"
    } else if has(&[
        "invalid", "must be", "expected", "unknown", "requires", "use ",
    ]) {
        "invalid_input"
    } else if has(&["internal", "panic", "500"]) {
        "internal"
    } else {
        "other"
    }
}

/// Report a failed command. `setup` reports `setup_failed` itself.
pub(crate) fn command_failed(home: &Path, word: &'static str, error: &str) {
    if word != "setup" {
        lastdb_node::usage::emit(
            home,
            "command_failed",
            &[
                ("command", PropValue::from(word)),
                ("code", PropValue::from(error_code(error))),
            ],
        );
    }
}

const NOTICE: &str = "LastDB sends anonymous usage counts (no data, no paths). Turn them off: lastdb telemetry usage off";

/// The outcome of `lastdb setup`: `setup_done` or `setup_failed`, and on a first
/// install the one-line notice (stderr, so `--json` keeps one object on stdout).
pub(crate) fn setup_finished(home: &Path, ok: bool, stage: &str, first_install: bool) {
    if ok {
        lastdb_node::usage::emit(
            home,
            "setup_done",
            &[("first_install", PropValue::from(first_install))],
        );
        if first_install && lastdb_node::usage::resolve(home).enabled {
            eprintln!("{NOTICE}");
        }
    } else {
        let stage = if stage == "service" {
            "service"
        } else {
            "other"
        };
        lastdb_node::usage::emit(home, "setup_failed", &[("stage", PropValue::from(stage))]);
    }
}

/// Setup starts: send `setup_started`. When `CI`, `DO_NOT_TRACK` or `LASTDB_TELEMETRY=off`
/// is set, record the off switch in the home instead. The service the setup starts does
/// not inherit this shell's environment, so the home carries the choice.
pub(crate) fn setup_started(home: &Path) {
    lastdb_node::usage::record_setup_scope(home);
    let state = lastdb_node::usage::resolve(home);
    if state.enabled {
        lastdb_node::usage::mark_today(home);
        lastdb_node::usage::emit_creating_home(home, "setup_started", &[]);
    } else if matches!(state.source, "ci" | "do_not_track" | "env") {
        // Setup is always run on purpose, so it records the choice even over an old setting.
        let _ = lastdb_node::usage::set_enabled(home, false);
    }
}

type Event = (&'static str, Vec<(&'static str, PropValue)>);

/// The event a command reports when it begins. Only a funnel start has one.
pub(crate) fn start_event(cmd: Option<&Command>) -> Option<Event> {
    let Command::Cloud(CloudCommand::Backup(backup)) = cmd? else {
        return None;
    };
    matches!(backup, BackupCommand::Connect(_)).then(|| ("cloud_signup_started", vec![]))
}

fn app_event(app: &AppCommand, ok: bool) -> Option<Event> {
    Some(match app {
        AppCommand::Publish(a) if a.dry_run || a.check => {
            ("app_publish_dry_run", vec![("ok", PropValue::from(ok))])
        }
        AppCommand::Publish(a) if ok && a.prepare.is_none() => {
            let channel = a
                .channel
                .as_deref()
                .filter(|c| matches!(*c, "next" | "stable"));
            (
                "app_publish",
                channel
                    .map(|c| ("channel", PropValue::from(c)))
                    .into_iter()
                    .collect(),
            )
        }
        _ if !ok => return None,
        AppCommand::Install { .. } => {
            ("app_install", vec![("source", PropValue::from("registry"))])
        }
        AppCommand::DevInstall(a) if a.check_phase.is_some() => return None,
        AppCommand::DevInstall(_) => ("app_install", vec![("source", PropValue::from("dev"))]),
        // `app_upgrade` is emitted by `app_cmds::lifecycle::upgrade_apps` only when an app release
        // actually changes, so scheduled no-op polls do not inflate upgrade counts.
        AppCommand::Remove { .. } => ("app_uninstall", vec![]),
        _ => return None,
    })
}

fn backup_event(backup: &BackupCommand) -> Option<Event> {
    Some(match backup {
        BackupCommand::Connect(_) => ("cloud_account_created", vec![]),
        BackupCommand::Restore(_) => ("restore_done", vec![("from", PropValue::from("phrase"))]),
        BackupCommand::Snapshot {
            erase_old_backup: true,
            ..
        } => (
            "backup_snapshot_done",
            vec![("kind", PropValue::from("erase_old"))],
        ),
        BackupCommand::Snapshot { .. } => ("backup_snapshot_done", vec![]),
        BackupCommand::Sweep { .. } => return None,
    })
}

/// The event a finished command reports, if any. Only an app dry run reports a failure.
pub(crate) fn outcome_event(cmd: Option<&Command>, ok: bool) -> Option<Event> {
    let cmd = cmd?;
    if let Command::App(app) = cmd {
        return app_event(app, ok);
    }
    if !ok {
        return None;
    }
    match cmd {
        Command::Cloud(CloudCommand::Backup(b)) => backup_event(b),
        Command::Cloud(CloudCommand::Account(CloudAccountCommand::Payment(
            CloudPaymentCommand::Checkout { .. },
        ))) => Some(("cloud_checkout_started", vec![])),
        Command::Pair(PairCommand::Qr { no_wait: false, .. } | PairCommand::Export { .. }) => {
            Some(("device_paired", vec![]))
        }
        Command::Pair(PairCommand::Import { commit: true, .. }) => Some(("device_paired", vec![])),
        Command::Upgrade(a) if a.rollback => Some(("upgrade_rolled_back", vec![])),
        _ => None,
    }
}

/// Send an event from [`start_event`] or [`outcome_event`].
pub(crate) fn report(home: &Path, event: Option<Event>) {
    if let Some((name, props)) = event {
        lastdb_node::usage::emit(home, name, &props);
    }
}
