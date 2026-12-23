//! Plain messages for two usage mistakes: an unknown subcommand and a bad `--data-dir`.

use super::cli_defs::{Cli, Command};
use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use std::path::Path;

/// Parse the command line. An unknown subcommand also lists the valid ones for
/// the command it was typed under, such as `lastdb cloud <x>`.
pub(crate) fn parse_cli() -> Cli {
    match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            crate::payment_warning::interactive(crate::data_dir_from_args(), None);
            let kind = error.kind();
            let _ = error.print();
            if kind == ErrorKind::InvalidSubcommand {
                if let Some(line) = valid_subcommands_line() {
                    eprintln!("{line}");
                }
            }
            std::process::exit(error.exit_code());
        }
    }
}

fn valid_subcommands_line() -> Option<String> {
    let mut cmd = Cli::command();
    let mut path = vec!["lastdb".to_owned()];
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--data-dir" || arg == "--db" {
            args.next();
        } else if arg.starts_with('-') {
            continue;
        } else if let Some(sub) = cmd.find_subcommand(&arg) {
            path.push(arg);
            cmd = sub.clone();
        } else {
            break;
        }
    }
    let names: Vec<String> = cmd
        .get_subcommands()
        .filter(|s| !s.is_hide_set())
        .map(|s| s.get_name().to_owned())
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "Valid subcommands: {}. Run '{} --help' for details.",
            names.join(", "),
            path.join(" ")
        )
    })
}

/// Refuse a `--data-dir` that is a file, for any command. For a command that
/// talks to a running node, also refuse a path that does not exist.
pub(crate) fn check_data_dir(data_dir: Option<&Path>, command: &Command) -> Result<(), String> {
    let Some(dir) = data_dir else { return Ok(()) };
    let shown = dir.display();
    match std::fs::metadata(dir) {
        Ok(meta) if !meta.is_dir() => Err(format!(
            "--data-dir {shown} is a file, not a directory. Pass the LastDB home directory, for example ~/.lastdb"
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && needs_existing_home(command) => {
            Err(format!(
                "--data-dir {shown} does not exist. Pass the LastDB home directory of a running node, for example ~/.lastdb, or omit --data-dir to use the default home"
            ))
        }
        _ => Ok(()),
    }
}

fn needs_existing_home(command: &Command) -> bool {
    matches!(
        command,
        Command::Mcp { .. }
            | Command::Read { .. }
            | Command::Write { .. }
            | Command::Ops { .. }
            | Command::Db(_)
            | Command::Admin(_)
    )
}
