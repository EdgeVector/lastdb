//! Machine-readable first use. App identity, installation and checks belong to the registry.
use super::app_registry_index::{key_reads, managed};
use super::cli_defs::CatalogSource;
use clap::Args;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[derive(Args, Debug)]
pub(crate) struct SetupArgs {
    /// Install an app by name (see 'lastdb app list') and accept its install steps.
    /// Its dependencies install automatically. Capitalization is optional.
    #[arg(long, value_name = "NAME")]
    app: Option<String>,
    /// Refuse this app anywhere in the selected dependency closure. Repeat for multiple apps.
    #[arg(long, value_name = "APP", requires = "app")]
    exclude_app: Vec<String>,
    /// Explicit automation mode. Setup always runs without prompting.
    #[arg(long)]
    non_interactive: bool,
    /// Print one result object to stdout, including the failed stage on error.
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    replace: super::launchd_labels::ReplaceArgs,
    #[command(flatten)]
    pub(crate) source: CatalogSource,
}

fn setup_app(
    home: &Path,
    id: &str,
    source: &CatalogSource,
    excluded: &[String],
) -> Result<Value, String> {
    let root = managed::app_root(id)?;
    super::app_cmds::pin_app_env(home, source.env.as_deref())?;
    super::app_cmds::install_selected(home, &[id.to_owned()], source, excluded)?;
    managed::install_poll(home)?;
    let _lock = managed::lock(&root)?;
    let receipt = managed::receipt(&root.join("current"))?;
    if receipt.inactive {
        return Err(format!("{id} is inactive"));
    }
    managed::verify(&root, Some(home), &receipt)?;
    key_reads::check(&root, home, &receipt)?;
    crate::origin_app::record_first_installed(
        home,
        &[id.to_owned()],
        std::slice::from_ref(&receipt),
    );
    Ok(json!({"id":id, "state":"ready", "revision":receipt.sha, "channel":receipt.channel}))
}

pub(crate) fn run(data_dir: Option<PathBuf>, args: &SetupArgs) -> Result<(), String> {
    args.replace.apply();
    let explicit_data_dir = data_dir.clone();
    let usage_home = lastdb_node::host::resolve_home(data_dir.clone()).ok();
    if let Some(home) = &usage_home {
        super::usage_ping::setup_started(home);
    }
    let mut result = json!({"schema_version":1, "ready":false, "database":null, "app":null});
    let mut stage = "home";
    let outcome = (|| {
        let home = lastdb_node::host::resolve_home(data_dir)?;
        result["home"] = json!(home);
        stage = "service";
        let (action, build) = super::upgrade::ensure_service(&home)?;
        result["database"] = json!({"state":"ready","action":action,"build":build});
        crate::agent_skill_setup::register(&home);
        if let Some(name) = &args.app {
            let id = name.trim().to_ascii_lowercase();
            stage = "app";
            result["app"] = json!({"id":id,"state":"unverified"});
            if !super::app_registry_index::valid_app_id(&id) {
                return Err("Use an app name from the first column of 'lastdb app list'.".into());
            }
            result["app"] = setup_app(&home, &id, &args.source, &args.exclude_app)?;
        }
        Ok::<(), String>(())
    })();
    match &outcome {
        Ok(()) => result["ready"] = json!(true),
        Err(detail) => {
            let code = match stage {
                "home" => "home_unavailable",
                "service" => "service_unavailable",
                _ => "app_unavailable",
            };
            result["error"] = json!({
                "stage": stage,
                "code": code,
                "detail": detail.as_str(),
                "retry": "Resolve the reported error and repeat the same setup command."
            });
        }
    }
    let installed_db = result["database"]["action"].as_str() == Some("installed");
    if let Some(home) = &usage_home {
        super::usage_ping::setup_finished(home, outcome.is_ok(), stage, installed_db);
    }
    let interactive = !args.non_interactive
        && !args.json
        && std::io::IsTerminal::is_terminal(&std::io::stdin())
        && std::io::IsTerminal::is_terminal(&std::io::stdout());
    if args.json {
        println!("{result}");
        if installed_db && outcome.is_ok() {
            eprintln!("{PHRASE_WARNING}");
        }
    } else if outcome.is_ok() {
        println!(
            "LastDB is ready at {}",
            result["home"].as_str().unwrap_or_default()
        );
        if let Some(id) = &args.app {
            println!("App {id} is ready.");
        }
        print_path_hint();
        if installed_db && interactive {
            super::identity_cmds::confirm_phrase_saved(explicit_data_dir);
        } else if installed_db {
            eprintln!("{PHRASE_WARNING}");
        }
    } else if installed_db {
        eprintln!("Save your 24-word recovery phrase offline: lastdb identity recovery-phrase");
    }
    outcome
}

const PHRASE_WARNING: &str = "WARNING: Your 24-word recovery phrase was not shown or confirmed. It is the only way to restore your LastDB Cloud backup on a new machine. Save it now: lastdb identity recovery-phrase";

fn print_path_hint() {
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return;
    };
    let local_bin = home.join(".local/bin");
    if !local_bin.join("lastdb").exists() {
        return;
    }
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    let mut dirs = std::env::split_paths(&path_var);
    let local_canon = std::fs::canonicalize(&local_bin).ok();
    for dir in &mut dirs {
        let same = dir == local_bin
            || local_canon.is_some() && std::fs::canonicalize(&dir).ok() == local_canon;
        if same {
            return;
        }
        if dir.join("lastdb").is_file() {
            println!(
                "Note: {} precedes {} on PATH. Put ~/.local/bin first (export PATH=\"$HOME/.local/bin:$PATH\") so 'lastdb' uses the managed install.",
                dir.display(),
                local_bin.display()
            );
            return;
        }
    }
    println!(
        "Note: add ~/.local/bin to your PATH (export PATH=\"$HOME/.local/bin:$PATH\") to run 'lastdb' from any shell."
    );
}
