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

fn load_phrase(data_dir: Option<PathBuf>) -> Result<Zeroizing<String>, String> {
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
    Ok(phrase)
}

/// Interactive setup step: show the phrase, then ask for two words by position until both
/// match. The home is already complete here, so leaving early (Ctrl-C, closed input) loses
/// nothing; the phrase can be shown again with `lastdb identity recovery-phrase`.
pub(crate) fn confirm_phrase_saved(data_dir: Option<PathBuf>) {
    let phrase = match load_phrase(data_dir) {
        Ok(p) => p,
        Err(e) => return eprintln!("Cannot show the recovery phrase: {e}"),
    };
    let words: Vec<&str> = phrase.split_whitespace().collect();
    println!("\nYour 24-word recovery phrase is the only way to restore your LastDB Cloud backup");
    println!("on a new machine. If you lose it, the backup cannot be recovered.");
    println!("Write it down and keep it offline. If you stop now, run 'lastdb identity recovery-phrase' to see it again.\n");
    for (i, w) in words.iter().enumerate() {
        println!("{:>2}. {w}", i + 1);
    }
    let n = words.len().max(2);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos() as usize);
    let (first, second) = (seed % n, (seed / n + 1 + seed % n) % n);
    let second = if second == first {
        (first + 1) % n
    } else {
        second
    };
    let (first, second) = (first.min(second), first.max(second));
    println!("\nTo confirm you saved it, type the requested words.");
    loop {
        let mut ok = true;
        for pos in [first, second] {
            eprint!("Word {}: ", pos + 1);
            let _ = io::stderr().flush();
            let mut line = String::new();
            if !matches!(io::stdin().lock().read_line(&mut line), Ok(n) if n > 0) {
                return eprintln!(
                    "\nNot confirmed. Run 'lastdb identity recovery-phrase' to save it later."
                );
            }
            ok &= words
                .get(pos)
                .is_some_and(|w| line.trim().eq_ignore_ascii_case(w));
        }
        if ok {
            return println!("Confirmed. Keep the phrase safe and offline.");
        }
        eprintln!("Those words do not match. Check your copy and try again.");
    }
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
    let phrase = load_phrase(data_dir)?;
    println!("\n=== LastDB recovery phrase (store offline; never share) ===");
    println!("{}", phrase.as_str());
    println!("===========================================================");
    println!("Use 'lastdb cloud restore --recovery-phrase-stdin --into <DIR>' on a new Mac to recover your account.");
    println!(
        "Note: 'lastdb cloud restore' recovers your default personal database from this phrase; it also recovers owned databases indexed in the personal snapshot. For older backups, supply '--database <id>' for each additional database. Joined databases require their share links or re-invitation."
    );
    Ok(())
}
