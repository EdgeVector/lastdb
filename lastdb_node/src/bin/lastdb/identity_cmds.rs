//! Identity inspection and TTY-gated recovery phrase display.

use clap::Subcommand;
use fold_db::security::Ed25519KeyPair;
use lastdb_node::offline_home::Directory;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::PathBuf;
use zeroize::Zeroizing;

#[derive(Subcommand, Debug)]
pub(crate) enum IdentityCommand {
    /// Display this home's 24-word recovery phrase in an interactive terminal.
    RecoveryPhrase {
        /// Skip the interactive confirmation prompt (still requires an interactive terminal).
        #[arg(long)]
        yes: bool,
    },
}

pub(crate) fn run(data_dir: Option<PathBuf>, cmd: &IdentityCommand) -> Result<(), String> {
    match *cmd {
        IdentityCommand::RecoveryPhrase { yes } => show_recovery_phrase(data_dir, yes),
    }
}

fn confirm_display() -> Result<(), String> {
    if !io::stdin().is_terminal() {
        return Err(
            "interactive confirmation requires a terminal on stdin; re-run interactively or pass --yes in a terminal".into(),
        );
    }
    eprint!(
        "WARNING: Anyone with your 24-word recovery phrase can decrypt and control your LastDB account.\nType SHOW to display your recovery phrase: "
    );
    io::stderr()
        .flush()
        .map_err(|e| format!("failed to write prompt: {e}"))?;
    let mut line = String::new();
    io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("failed to read confirmation: {e}"))?;
    if line.trim() != "SHOW" {
        return Err("aborted; recovery phrase was not displayed".into());
    }
    Ok(())
}

fn show_recovery_phrase(data_dir: Option<PathBuf>, yes: bool) -> Result<(), String> {
    if !io::stdout().is_terminal() {
        return Err(
            "refusing to print recovery phrase to non-terminal output; run 'lastdb identity recovery-phrase' directly in a terminal".into(),
        );
    }
    if !yes {
        confirm_display()?;
    }
    let home = lastdb_node::host::resolve_home(data_dir)?;
    let opened = match (home.parent(), home.file_name()) {
        (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => {
            std::fs::canonicalize(parent).map_or_else(|_| home.clone(), |p| p.join(name))
        }
        _ => home.clone(),
    };
    let dir = Directory::open(&opened).map_err(|e| e.to_string())?;
    let seed = dir.identity_seed()?.ok_or_else(|| {
        format!(
            "no identity.key found in {}; run 'lastdb setup' first",
            home.display()
        )
    })?;
    let _pair =
        Ed25519KeyPair::from_secret_key(seed.as_ref()).map_err(|_| "invalid home identity key")?;
    let phrase = Zeroizing::new(
        bip39::Mnemonic::from_entropy(seed.as_ref())
            .map_err(|_| "cannot encode recovery phrase from identity key")?
            .to_string(),
    );
    println!("\n=== LastDB recovery phrase (store offline; never share) ===");
    println!("{}", phrase.as_str());
    println!("===========================================================");
    println!("Use 'lastdb cloud restore --recovery-phrase-stdin --into <DIR>' on a new Mac to recover your account.");
    println!(
        "Note: 'lastdb cloud restore' recovers your default personal database from this phrase; owned non-default databases also require '--database <id>', and joined shared databases require their share links or re-invitation."
    );
    Ok(())
}
