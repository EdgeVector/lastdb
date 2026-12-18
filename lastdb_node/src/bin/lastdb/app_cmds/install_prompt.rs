//! Interactive TTY prompt for the install steps of the apps a person named.
//! Dependencies in the same plan are listed, and install without a question.

use std::collections::BTreeSet;
use std::io::{self, Write};

use crate::app_registry_index::dependency_transaction::{self as transaction, DependencyPlan};

pub(super) fn confirm(
    document: &DependencyPlan,
    prepared: &[transaction::Prepared],
    dependencies: &BTreeSet<String>,
) -> Result<bool, String> {
    eprintln!("Proposed app changes:");
    for p in prepared {
        let role = if dependencies.contains(&p.row.entry.app_id) {
            " (dependency, installs automatically)"
        } else {
            ""
        };
        let from = p
            .prior
            .as_ref()
            .map_or("not installed", |r| r.app_version.as_str());
        eprintln!(
            "  {}{role}: {from} -> {} ({}, sha {})",
            p.row.entry.app_id, p.row.entry.app_version, p.row.entry.channel, p.row.entry.sha
        );
        eprintln!("    publisher: {}", p.row.entry.publisher_key);
        print_access(p.row.entry.access.as_ref());
        crate::app_registry_index::managed_manifest::print_install_steps(&p.instructions);
    }
    eprintln!(
        "Install instructions: {}",
        serde_json::to_string_pretty(document).map_err(|e| e.to_string())?
    );
    eprint!("Install these apps with these instructions? [y/N] ");
    io::stderr().flush().map_err(|e| e.to_string())?;
    let mut answer = String::new();
    io::stdin()
        .read_line(&mut answer)
        .map_err(|e| e.to_string())?;
    if matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        return Ok(true);
    }
    Err("installation declined; nothing was changed".into())
}

/// The readable list of what the app can reach is printed once before this
/// prompt (`print_access_preview`); only the high-privilege warnings repeat here.
fn print_access(access: Option<&app_identity_crypto::Access>) {
    if let Some(access) = access {
        if matches!(access.read, app_identity_crypto::SchemaSet::All(_))
            || matches!(access.write, app_identity_crypto::SchemaSet::All(_))
        {
            eprintln!(
                "    high-privilege schema access: '*' grants access to every schema in the database"
            );
        }
        for ext in &access.extensions {
            if let Some(note) = high_privilege_extension_note(ext) {
                eprintln!("    high-privilege extension '{ext}': {note}");
            }
        }
    } else {
        eprintln!("    access: missing (invalid)");
    }
}

fn high_privilege_extension_note(ext: &str) -> Option<&'static str> {
    match ext {
        "app_bind" => Some("grants cross-app launching and per-app database socket delegation"),
        "databases" => {
            Some("grants database creation, schema placement, and whole-database sharing")
        }
        "mailbox" => Some("grants node-signed statements and encrypted cloud mailbox transport"),
        _ => None,
    }
}
