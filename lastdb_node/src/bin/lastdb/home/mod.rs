//! `lastdb home`: copy a home into a new home across a home format change
//! (`docs/home-format-change.md`). Reads one running node and writes another
//! through their owner sockets, using the `lastdb_api` contract types end to end.
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use clap::{Parser, ValueEnum};

mod catalog;
mod flow;
mod ops;
mod previous_catalog;
mod previous_databases;
mod previous_read;
mod records;
mod report;

/// Copy mode of `lastdb home`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum Mode {
    Precheck,
    Plan,
    Copy,
    Verify,
}

/// Arguments of `lastdb home`.
#[derive(Clone, Debug, Parser)]
#[command(
    name = "lastdb home",
    about = "Copy a LastDB home into a new home across a home format change"
)]
pub(crate) struct Args {
    mode: Mode,
    #[arg(long)]
    source_socket: PathBuf,
    #[arg(long)]
    target_socket: Option<PathBuf>,
    /// Where file bytes are placed (copy needs it); keep it while records name them.
    #[arg(long)]
    files_dir: Option<PathBuf>,
    #[arg(long, default_value_t = false)]
    skip_inline: bool,
    /// Copy owned databases that have members (they get a new id).
    #[arg(long, default_value_t = false)]
    accept_new_id: bool,
    /// Retired flag from the former relay log sync (Direct Sync nodes refuse `--erase-old-backup`).
    #[arg(long, default_value_t = false)]
    erase_old_backup: bool,
    #[arg(long)]
    report: Option<PathBuf>,
}

pub(super) fn run(home: Option<&Path>, args: Vec<OsString>) -> Result<(), String> {
    if home.is_some() {
        return Err(
            "home names both nodes by their sockets: pass --source-socket and --target-socket"
                .into(),
        );
    }
    let args =
        match Args::try_parse_from(std::iter::once(OsString::from("lastdb home")).chain(args)) {
            Ok(args) => args,
            Err(error) => error.exit(),
        };
    validate(&args)?;
    let code = flow::run(&args)?;
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
}

fn validate(args: &Args) -> Result<(), String> {
    if args.mode != Mode::Precheck {
        let Some(target_socket) = args.target_socket.as_ref() else {
            return Err("name a target socket other than the source".into());
        };
        let source = std::fs::canonicalize(&args.source_socket)
            .unwrap_or_else(|_| args.source_socket.clone());
        let target = std::fs::canonicalize(target_socket).unwrap_or_else(|_| target_socket.clone());
        if source == target {
            return Err("name a target socket other than the source".into());
        }
    }
    if args.erase_old_backup && args.mode != Mode::Copy {
        return Err("--erase-old-backup applies to copy".into());
    }
    if args.mode == Mode::Copy && args.files_dir.is_none() {
        return Err(
            "copy needs --files-dir: a lasting folder for the bytes of records' files".into(),
        );
    }
    Ok(())
}
