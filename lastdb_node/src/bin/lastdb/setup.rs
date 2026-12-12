//! Machine-readable first use. App identity, installation and checks belong to the registry.
use super::app_registry_index::{key_reads, managed};
use super::cli_defs::CatalogSource;
use clap::Args;
use serde::Serialize;
use std::path::{Path, PathBuf};

/// `lastdb setup --json`: one result object. Fields are declared in sorted key order, the
/// order this object has always printed in.
#[derive(Serialize)]
struct SetupResult {
    app: Option<SetupApp>,
    database: Option<SetupDatabase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<SetupError>,
    /// Absent when the home could not be resolved.
    #[serde(skip_serializing_if = "Option::is_none")]
    home: Option<PathBuf>,
    ready: bool,
    schema_version: u32,
}

#[derive(Serialize)]
struct SetupDatabase {
    action: &'static str,
    build: String,
    state: &'static str,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum SetupAppState {
    Unverified,
    Ready,
}

/// The `app` object: `unverified` while the app stage runs, or `ready` with its revision.
#[derive(Serialize)]
struct SetupApp {
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<String>,
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    state: SetupAppState,
}

impl SetupApp {
    fn unverified(id: String) -> Self {
        Self {
            channel: None,
            id,
            revision: None,
            state: SetupAppState::Unverified,
        }
    }
}

#[derive(Serialize)]
struct SetupError {
    code: &'static str,
    detail: String,
    retry: String,
    stage: &'static str,
}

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
) -> Result<SetupApp, String> {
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
    Ok(SetupApp {
        channel: Some(receipt.channel),
        id: id.to_owned(),
        revision: Some(receipt.sha),
        state: SetupAppState::Ready,
    })
}

pub(crate) fn run(data_dir: Option<PathBuf>, args: &SetupArgs) -> Result<(), String> {
    args.replace.apply();
    let explicit_data_dir = data_dir.clone();
    let usage_home = lastdb_node::host::resolve_home(data_dir.clone()).ok();
    if let Some(home) = &usage_home {
        super::usage_ping::setup_started(home);
    }
    let mut result = SetupResult {
        app: None,
        database: None,
        error: None,
        home: None,
        ready: false,
        schema_version: 1,
    };
    let mut stage = "home";
    let outcome = (|| {
        let home = lastdb_node::host::resolve_home(data_dir)?;
        result.home = Some(home.clone());
        stage = "service";
        let (action, build) = super::upgrade::ensure_service(&home)?;
        result.database = Some(SetupDatabase {
            action,
            build,
            state: "ready",
        });
        crate::agent_skill_setup::register(&home);
        if let Some(name) = &args.app {
            let id = name.trim().to_ascii_lowercase();
            stage = "app";
            result.app = Some(SetupApp::unverified(id.clone()));
            if !super::app_registry_index::valid_app_id(&id) {
                return Err("Use an app name from the first column of 'lastdb app list'.".into());
            }
            result.app = Some(setup_app(&home, &id, &args.source, &args.exclude_app)?);
        }
        Ok::<(), String>(())
    })();
    match &outcome {
        Ok(()) => result.ready = true,
        Err(detail) => {
            let code = match stage {
                "home" => "home_unavailable",
                "service" => "service_unavailable",
                _ => "app_unavailable",
            };
            result.error = Some(SetupError {
                code,
                detail: detail.clone(),
                retry: "Resolve the reported error and repeat the same setup command.".into(),
                stage,
            });
        }
    }
    let installed_db = result
        .database
        .as_ref()
        .is_some_and(|database| database.action == "installed");
    if let Some(home) = &usage_home {
        super::usage_ping::setup_finished(home, outcome.is_ok(), stage, installed_db);
    }
    let interactive = !args.non_interactive
        && !args.json
        && std::io::IsTerminal::is_terminal(&std::io::stdin())
        && std::io::IsTerminal::is_terminal(&std::io::stdout());
    if args.json {
        println!("{}", serde_json::to_string(&result).unwrap_or_default());
        if installed_db && outcome.is_ok() {
            eprintln!("{PHRASE_WARNING}");
        }
    } else if outcome.is_ok() {
        println!(
            "LastDB is ready at {}",
            result.home.as_deref().unwrap_or(Path::new("")).display()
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
