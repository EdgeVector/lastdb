//! Interactive TTY approval prompt for app installs and dependency plans.

use std::collections::BTreeSet;
use std::io::{self, Write};

use serde_json::Value;

use crate::app_registry_index::dependency_transaction as transaction;

pub(super) fn confirm(
    document: &Value,
    prepared: &[transaction::Prepared],
    roots: &BTreeSet<String>,
    needs_install: bool,
    needs_dependency_plan: bool,
) -> Result<bool, String> {
    eprintln!("Proposed app changes:");
    for p in prepared {
        let role = if roots.contains(&p.row.entry.app_id) {
            ""
        } else {
            " (dependency)"
        };
        let from = p
            .prior
            .as_ref()
            .map_or("not installed", |r| r.version.as_str());
        eprintln!(
            "  {}{role}: {from} -> {} ({}, sha {})",
            p.row.entry.app_id, p.row.entry.app_version, p.row.entry.channel, p.row.entry.sha
        );
        eprintln!("    publisher: {}", p.row.entry.publisher_key);
        print_access(p.row.entry.access.as_ref());
        print_install_steps(&p.instructions);
    }
    if needs_install || needs_dependency_plan {
        eprintln!(
            "Install instructions: {}",
            serde_json::to_string_pretty(document).map_err(|e| e.to_string())?
        );
    }
    eprint!(
        "{} [y/N] ",
        if needs_dependency_plan {
            "Install or upgrade these dependencies and apply this plan?"
        } else {
            "Install these apps with these instructions?"
        }
    );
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
        "dependency_data" => Some(
            "lets the app read and write each declared dependency's data folder inside its sandbox",
        ),
        _ => None,
    }
}

fn print_install_steps(install: &Value) {
    for phase in ["prepare", "post_install", "probe"] {
        let Some(steps) = install.get(phase).and_then(Value::as_array) else {
            continue;
        };
        for step in steps {
            let Some(argv) = step.get("argv").and_then(Value::as_array) else {
                continue;
            };
            let cmd = argv
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ");
            if !cmd.is_empty() {
                eprintln!("    {phase}: {cmd}");
            }
        }
    }
    crate::app_registry_index::background::print_background(install);
    if let Some(links) = install.get("links").and_then(Value::as_array) {
        let shown: Vec<String> = links
            .iter()
            .filter_map(|link| {
                let command = link.get("command").and_then(Value::as_str)?;
                let source = link.get("source").and_then(Value::as_str)?;
                Some(format!("{command} -> {source}"))
            })
            .collect();
        if !shown.is_empty() {
            eprintln!("    links: {}", shown.join(", "));
        }
    }
}
