// Tiny socket-only LastDB operator CLI.
// Included from `lastdb.rs` for the shipping CLI. The embedded feature does
// not include this file: Seatbelt, launchd, and the updater are not linked.

#[path = "lastdb/admin_cmds.rs"]
mod admin_cmds;
#[path = "lastdb/app_registry_index/agent_skill_setup.rs"]
mod agent_skill_setup;
#[path = "lastdb/alternate_index_cmd.rs"]
mod alternate_index_cmd;
#[path = "lastdb/app_cmds.rs"]
mod app_cmds;
#[path = "lastdb/app_databases.rs"]
mod app_databases;
#[path = "lastdb/app_registry_index/mod.rs"]
mod app_registry_index;
#[path = "lastdb/app_run.rs"]
mod app_run;
#[path = "lastdb/app_sandbox.rs"]
mod app_sandbox;
#[path = "lastdb/cli_defs.rs"]
mod cli_defs;
#[path = "lastdb/cli_errors.rs"]
mod cli_errors;
#[path = "lastdb/cloud_cmds.rs"]
mod cloud_cmds;
#[path = "lastdb/dev.rs"]
mod dev;
#[path = "lastdb/home/mod.rs"]
mod home;
#[path = "lastdb/identity_cmds.rs"]
mod identity_cmds;
#[path = "lastdb/launchd_labels.rs"]
mod launchd_labels;
#[path = "lastdb/mcp/mod.rs"]
mod mcp;
#[path = "lastdb/ops_cmds.rs"]
mod ops_cmds;
#[path = "lastdb/origin_app.rs"]
mod origin_app;
#[path = "lastdb/pair_cmds.rs"]
mod pair_cmds;
#[path = "lastdb/payment_warning.rs"]
mod payment_warning;
#[path = "lastdb/record_cmds.rs"]
mod record_cmds;
#[path = "lastdb/setup.rs"]
mod setup;
#[path = "lastdb/snapshot_line.rs"]
mod snapshot_line;
#[path = "lastdb/status_lines.rs"]
mod status_lines;
#[path = "lastdb/telemetry_cmds.rs"]
mod telemetry_cmds;
#[path = "lastdb/uds_client.rs"]
mod uds_client;
#[path = "lastdb/upgrade/mod.rs"]
mod upgrade;
#[path = "lastdb/usage_line.rs"]
mod usage_line;
#[path = "lastdb/usage_ping.rs"]
mod usage_ping;

use admin_cmds::*;
use alternate_index_cmd::alternate_index;
use cli_defs::*;
use cloud_cmds::*;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
pub(crate) use uds_client::*;

pub(crate) fn block_on<T>(
    label: &str,
    future: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot construct {label} runtime: {e}"))?
        .block_on(future)
}

pub(crate) fn write_new_private_file(out: &Path, bytes: &[u8], label: &str) -> Result<(), String> {
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let directory =
        std::fs::File::open(parent).map_err(|e| format!("cannot open {label} directory: {e}"))?;
    let tmp = out.with_file_name(format!(".lastdb-{}.pending", uuid::Uuid::new_v4()));
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| format!("cannot create {label}: {e}"))?;
    let result = file
        .write_all(bytes)
        .and_then(|()| file.sync_all())
        .and_then(|()| std::fs::hard_link(&tmp, out));
    let cleanup = std::fs::remove_file(&tmp);
    result.map_err(|e| format!("cannot publish {label} to a new file: {e}"))?;
    cleanup
        .and_then(|()| directory.sync_all())
        .map_err(|e| format!("cannot sync {label}: {e}"))
}

fn data_dir_from_args() -> Option<std::path::PathBuf> {
    let mut args = std::env::args_os().skip(1);
    let mut data_dir = None;
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        if arg == "--data-dir" {
            data_dir = args.next().map(std::path::PathBuf::from);
            break;
        }
        if let Some(raw) = arg.to_str().and_then(|s| s.strip_prefix("--data-dir=")) {
            data_dir = Some(std::path::PathBuf::from(raw));
            break;
        }
    }
    data_dir
}

/// `--json` on the command line: a failure prints the one error envelope on stdout.
fn json_requested() -> bool {
    std::env::args_os().skip(1).any(|arg| arg == "--json")
}

fn main() {
    // The contracts job of CI reads the frozen command list from the program that ships.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == cli_defs::frozen::EMIT_ARGUMENT)
    {
        match cli_defs::frozen::frozen_list_json() {
            Ok(list) => println!("{list}"),
            Err(error) => {
                eprintln!("error: {error}");
                std::process::exit(1);
            }
        }
        return;
    }
    // Before any event. The daemon installs the same resolver when it pins the home.
    lastdb_node::cloud::install_usage_credentials_resolver();
    observability::set_service_name("lastdb");
    let telemetry_home = lastdb_node::host::resolve_home(data_dir_from_args()).ok();
    let _sentry =
        match observability::layers::error::init_user_sentry_client(telemetry_home.as_deref()) {
            Ok(guard) => guard,
            Err(error) => {
                eprintln!("lastdb: {error}");
                std::process::exit(1);
            }
        };
    std::panic::set_hook(Box::new(|info| {
        let p = info.payload();
        let m = p
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| p.downcast_ref::<&str>().copied());
        if m.is_some_and(|m| {
            (m.starts_with("failed printing to stdout")
                || m.starts_with("failed printing to stderr"))
                && (m.contains("os error 32") || m.contains("Broken pipe"))
        }) {
            std::process::exit(141);
        }
        observability::crash::on_panic(info);
    }));
    if let Some(error) = app_run::run_if_app_command() {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
    let cli = cli_errors::parse_cli();
    payment_warning::interactive(cli.data_dir.clone(), cli.command.as_ref());
    let result = run(cli);
    lastdb_node::usage::finish();
    if let Err(error) = result {
        // The message goes to stderr either way; under --json stdout also carries the envelope.
        eprintln!("error: {error}");
        if json_requested() {
            app_cmds::print_json_failure(&error);
        }
        std::process::exit(app_cmds::exit_status_for(&error));
    }
}

/// Run the command with its anonymous usage counts: `daily_active` starts first and
/// goes out while the command works; `command_failed` follows a failure.
fn run(cli: Cli) -> Result<(), String> {
    let usage_home = lastdb_node::host::resolve_home(cli.data_dir.clone()).ok();
    // The update job and the service run in the background, and `dev` and `home` replace this
    // process before a send could finish. None of them is a counted foreground command.
    let counted = usage_ping::counted_target(cli.command.as_ref())
        && !matches!(
            cli.command,
            Some(
                Command::Telemetry(_)
                    | Command::Upgrade(_)
                    | Command::Service(_)
                    | Command::Setup(_)
                    | Command::Dev { .. }
                    | Command::Home { .. }
            )
        );
    if let Some(home) = usage_home
        .as_deref()
        .filter(|_| !matches!(cli.command, Some(Command::Telemetry(_))))
    {
        // A home made or used under `CI` or `DO_NOT_TRACK` keeps the opt-out for the daemon.
        let creates = matches!(
            cli.command,
            Some(
                Command::Upgrade(_)
                    | Command::Service(_)
                    | Command::Dev { .. }
                    | Command::Home { .. }
            )
        );
        lastdb_node::usage::record_env_opt_out(home, creates);
    }
    usage_ping::hint_environment(usage_home.as_deref(), cli.command.as_ref());
    let word = usage_ping::command_word(cli.command.as_ref());
    if let Some(home) = usage_home.as_deref().filter(|_| counted) {
        lastdb_node::usage::daily_active(home);
    }
    let (start, planned) = (
        usage_ping::start_event(cli.command.as_ref()),
        usage_ping::outcome_event(cli.command.as_ref(), true),
    );
    let failed_plan = usage_ping::outcome_event(cli.command.as_ref(), false);
    let home = usage_home.as_deref().filter(|_| counted);
    if let Some(home) = home {
        usage_ping::report(home, start);
    }
    let result = run_command(cli);
    if let Some(home) = home {
        match &result {
            Ok(()) => usage_ping::report(home, planned),
            Err(error) => {
                usage_ping::report(home, failed_plan);
                usage_ping::command_failed(home, word, error);
            }
        }
    }
    result
}

fn run_command(cli: Cli) -> Result<(), String> {
    let cmd = cli.command.unwrap_or(Command::Status {
        json: false,
        timeout: None,
    });
    cli_errors::check_data_dir(cli.data_dir.as_deref(), &cmd)?;
    let db_scoped = matches!(
        &cmd,
        Command::App(AppCommand::Run { .. } | AppCommand::Prepare { .. })
    );
    if cli.db.is_some() && !db_scoped {
        return Err("--db requires app run or app prepare".into());
    }
    match cmd {
        Command::Status { json, timeout } => {
            if !status(cli.data_dir, json, timeout)? {
                std::process::exit(app_cmds::NOT_RUNNING_EXIT);
            }
            Ok(())
        }
        Command::Mcp {
            read_only,
            allow_apps,
            allow_sharing,
        } => mcp::run(cli.data_dir, read_only, allow_apps, allow_sharing),
        Command::Setup(args) => setup::run(cli.data_dir, &args),
        Command::Cloud(CloudCommand::Backup(b)) => backup_command(cli.data_dir, b),
        Command::Cloud(CloudCommand::Account(c)) => cloud_account_command(cli.data_dir, c),
        Command::Identity(c) => identity_cmds::run(cli.data_dir, &c),
        Command::Pair(c) => pair_cmds::run(cli.data_dir, c),
        Command::Telemetry(c) => telemetry_cmds::run(cli.data_dir, &c),
        Command::Db(DatabaseCommand::List { json }) => list_databases(cli.data_dir, json),
        Command::Db(DatabaseCommand::Create { name, json }) => {
            create_database(cli.data_dir, &name, json)
        }
        Command::Admin(a) => run_admin(cli.data_dir, a),
        Command::App(a) => app_run::dispatch(cli.data_dir, a, cli.db.as_deref()),
        Command::Dev { args } => dev::run(cli.data_dir.as_deref(), args),
        Command::Home { args } => home::run(cli.data_dir.as_deref(), args),
        Command::DevRelay { store, port } => {
            block_on("local relay", reference_relay::serve_local(store, port))
        }
        Command::Upgrade(a) => upgrade::run_upgrade(cli.data_dir, &a),
        Command::Service(c) => upgrade::run_service(cli.data_dir, &c),
        Command::Ops {
            by_count,
            json,
            since,
        } => ops_cmds::ops(cli.data_dir, by_count, json, since.as_deref()),
        #[cfg(feature = "direct-r2-dev")]
        Command::Read {
            request,
            restored: true,
        } => record_cmds::restored(cli.data_dir, request.as_deref()),
        Command::Read { request, .. } => record_cmds::read(cli.data_dir, request.as_deref()),
        Command::Write { request } => record_cmds::write(cli.data_dir, request.as_deref()),
    }
}
