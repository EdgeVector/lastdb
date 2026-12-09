//! Owner CLI for device pairing. It never opens the app socket.

use std::path::PathBuf;

use clap::Subcommand;
use lastdb_node::host::resolve_home;
use lastdb_node::pairing;
use serde::Serialize;

#[derive(Subcommand, Debug)]
pub(crate) enum PairCommand {
    /// Show this device's pairing code. The code holds no secrets.
    ShowCode {
        #[arg(long)]
        json: bool,
    },
    /// Seal this node's identity into the mailbox named by the new device's code.
    Export {
        payload: String,
        #[arg(long)]
        json: bool,
    },
    /// Open a pairing object. `--preview` prints the node; `--commit` installs it.
    Import {
        payload: String,
        /// Print the node name and fingerprint without writing this home.
        #[arg(long)]
        preview: bool,
        /// Write the paired identity and a fresh device id.
        #[arg(long)]
        commit: bool,
        /// The fingerprint `--preview` printed.
        #[arg(long)]
        confirm: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Seal a non-secret canary under the reserved pairing namespace.
    SealCanary {
        #[arg(long)]
        json: bool,
    },
}

pub(crate) fn run(data_dir: Option<PathBuf>, cmd: PairCommand) -> Result<(), String> {
    let home = resolve_home(data_dir)?;
    match cmd {
        PairCommand::ShowCode { json } => print_code(pairing::show_code(&home)?, json),
        PairCommand::Export { payload, json } => print_json(
            crate::block_on("pairing export", pairing::export(&home, &payload))?,
            json,
        ),
        PairCommand::Import {
            payload,
            preview,
            commit,
            confirm,
            json,
        } => import(&home, &payload, preview, commit, confirm, json),
        PairCommand::SealCanary { json } => {
            let object = pairing::seal_canary(&home)?;
            if json {
                print_value(&Canary { object })
            } else {
                println!("{object}");
                Ok(())
            }
        }
    }
}

fn import(
    home: &std::path::Path,
    payload: &str,
    preview: bool,
    commit: bool,
    confirm: Option<String>,
    json: bool,
) -> Result<(), String> {
    match (preview, commit) {
        (true, false) => print_json(
            crate::block_on("pairing preview", pairing::preview(home, payload))?,
            json,
        ),
        (false, true) => {
            let confirm = confirm.ok_or_else(|| {
                "pairing import --commit requires --confirm <fingerprint>".to_string()
            })?;
            print_json(
                crate::block_on("pairing commit", pairing::commit(home, payload, &confirm))?,
                json,
            )
        }
        _ => Err("pairing import requires exactly one of --preview or --commit".into()),
    }
}

fn print_code(payload: String, json: bool) -> Result<(), String> {
    if json {
        print_value(&Code { payload })
    } else {
        println!("{payload}");
        Ok(())
    }
}

fn print_json<T: Serialize>(value: T, json: bool) -> Result<(), String> {
    let text = if json {
        serde_json::to_string(&value)
    } else {
        serde_json::to_string_pretty(&value)
    };
    println!("{}", text.map_err(|error| error.to_string())?);
    Ok(())
}

fn print_value<T: Serialize>(value: &T) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|error| error.to_string())?
    );
    Ok(())
}

#[derive(Serialize)]
struct Code {
    payload: String,
}

#[derive(Serialize)]
struct Canary {
    object: String,
}
