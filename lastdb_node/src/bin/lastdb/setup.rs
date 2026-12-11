//! Machine-readable first use. App identity, installation and checks belong to the registry.
use super::app_cmds::{PendingApproval, PendingState};
use super::app_registry_index::dependency_transaction::DependencyPlan;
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
    NeedsDependencyApproval,
    NeedsInstallConsent,
    DependencyPlanChanged,
}

impl From<PendingState> for SetupAppState {
    fn from(state: PendingState) -> Self {
        match state {
            PendingState::NeedsDependencyApproval => Self::NeedsDependencyApproval,
            PendingState::NeedsInstallConsent => Self::NeedsInstallConsent,
            PendingState::DependencyPlanChanged => Self::DependencyPlanChanged,
        }
    }
}

/// The `app` object: `unverified` while the app stage runs, `ready` with its revision, or a
/// pending approval with the plan and the hash to approve.
#[derive(Serialize)]
struct SetupApp {
    /// Present (null or a hash) only for a pending approval.
    #[serde(skip_serializing_if = "Option::is_none")]
    accept_dependency_plan: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<String>,
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<DependencyPlan>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    state: SetupAppState,
}

impl SetupApp {
    fn unverified(id: String) -> Self {
        Self {
            accept_dependency_plan: None,
            channel: None,
            id,
            plan: None,
            revision: None,
            state: SetupAppState::Unverified,
        }
    }
}

#[derive(Serialize)]
struct SetupError {
    /// Present (null or a hash) only for a pending approval.
    #[serde(skip_serializing_if = "Option::is_none")]
    accept_dependency_plan: Option<Option<String>>,
    code: &'static str,
    detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<DependencyPlan>,
    retry: String,
    stage: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<PendingState>,
}

#[derive(Args, Debug)]
pub(crate) struct SetupArgs {
    /// Install an app by name (see 'lastdb app list') and accept its install steps.
    /// Capitalization is optional.
    #[arg(long, value_name = "NAME")]
    app: Option<String>,
    /// Refuse this app anywhere in the selected dependency closure. Repeat for multiple apps.
    #[arg(long, value_name = "APP", requires = "app")]
    exclude_app: Vec<String>,
    /// Approve exactly the displayed dependency plan. Never read from the environment.
    #[arg(long, value_name = "SHA256", requires = "app")]
    accept_dependency_plan: Option<String>,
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
    dependency_plan: Option<&str>,
) -> Result<SetupApp, String> {
    let root = managed::app_root(id)?;
    super::app_cmds::pin_app_env(home, source.env.as_deref())?;
    super::app_cmds::install_selected(
        home,
        (true, None, dependency_plan),
        false,
        &[id.to_owned()],
        source,
        excluded,
    )?;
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
        accept_dependency_plan: None,
        channel: Some(receipt.channel),
        id: id.to_owned(),
        plan: None,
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
    let mut outcome = (|| {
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
            result.app = Some(setup_app(
                &home,
                &id,
                &args.source,
                &args.exclude_app,
                args.accept_dependency_plan.as_deref(),
            )?);
        }
        Ok::<(), String>(())
    })();
    let mut is_pending_plan = false;
    match &mut outcome {
        Ok(()) => result.ready = true,
        Err(detail) => {
            let code = match stage {
                "home" => "home_unavailable",
                "service" => "service_unavailable",
                _ => "app_unavailable",
            };
            if let Some(pending) = super::app_cmds::pending_dependency_error(detail) {
                *detail = apply_pending_error(&mut result, stage, code, pending);
                is_pending_plan = true;
            } else {
                result.error = Some(SetupError {
                    accept_dependency_plan: None,
                    code,
                    detail: detail.clone(),
                    plan: None,
                    retry: "Resolve the reported error and repeat the same setup command.".into(),
                    stage,
                    state: None,
                });
            }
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
    } else if is_pending_plan {
        if installed_db {
            eprintln!("Save your 24-word recovery phrase offline: lastdb identity recovery-phrase");
        }
        if let Some(app) = &result.app {
            print_pending_dependency_plan(app, explicit_data_dir.as_deref(), args);
        }
    } else if installed_db {
        eprintln!("Save your 24-word recovery phrase offline: lastdb identity recovery-phrase");
    }
    outcome
}

const PHRASE_WARNING: &str = "WARNING: Your 24-word recovery phrase was not shown or confirmed. It is the only way to restore your LastDB Cloud backup on a new machine. Save it now: lastdb identity recovery-phrase";

fn apply_pending_error(
    result: &mut SetupResult,
    stage: &'static str,
    code: &'static str,
    pending: PendingApproval,
) -> String {
    let state = pending.state;
    let has_dep_changes = pending.plan.has_dependency_changes();
    let plan_hash = pending.plan_hash().map(str::to_owned);
    let (clean, retry) = match (state, plan_hash.as_deref()) {
        (PendingState::DependencyPlanChanged, Some(hash)) => (
            format!(
                "the accepted dependency plan does not match; review the updated dependency plan and repeat with --accept-dependency-plan {hash}"
            ),
            format!(
                "Review the updated dependency plan and repeat the setup command with --accept-dependency-plan {hash}."
            ),
        ),
        (PendingState::DependencyPlanChanged, None) if !has_dep_changes => (
            "the accepted dependency plan does not match; all required dependencies are already installed, so repeat without --accept-dependency-plan"
                .to_owned(),
            "Repeat the setup command without --accept-dependency-plan.".to_owned(),
        ),
        (_, Some(hash)) => (
            format!("review the dependency plan and repeat with --accept-dependency-plan {hash}"),
            format!(
                "Review the dependency plan and repeat the setup command with --accept-dependency-plan {hash}."
            ),
        ),
        (_, None) => (
            "the accepted dependency plan does not match; nothing was changed".to_owned(),
            "Review the updated dependency plan and repeat the setup command with its --accept-dependency-plan hash."
                .to_owned(),
        ),
    };
    let id = result
        .app
        .as_ref()
        .map(|app| app.id.clone())
        .unwrap_or_default();
    result.app = Some(SetupApp {
        accept_dependency_plan: Some(plan_hash.clone()),
        channel: None,
        id,
        plan: Some(pending.plan.clone()),
        revision: None,
        state: state.into(),
    });
    result.error = Some(SetupError {
        accept_dependency_plan: Some(plan_hash),
        code,
        detail: clean.clone(),
        plan: Some(pending.plan),
        retry,
        stage,
        state: Some(state),
    });
    clean
}

fn print_pending_dependency_plan(app: &SetupApp, data_dir: Option<&Path>, args: &SetupArgs) {
    if matches!(app.state, SetupAppState::DependencyPlanChanged) {
        eprintln!("The accepted dependency plan no longer matches. Updated dependency plan:");
    } else {
        eprintln!("Dependency plan requires approval:");
    }
    if let Some(plan) = &app.plan {
        for change in &plan.changes {
            let role = if change.dependency {
                " (dependency)"
            } else {
                ""
            };
            let from = change.from.as_deref().unwrap_or("not installed");
            eprintln!(
                "  {}{role}: {from} -> {} ({}, sha {})",
                change.app, change.to, change.channel, change.sha
            );
            eprintln!("    publisher: {}", change.publisher);
            crate::app_registry_index::managed_manifest::print_install_steps(&change.install);
        }
    }
    // `apply_pending_error` already fell back to the plan's own hash.
    let hash = app
        .accept_dependency_plan
        .as_ref()
        .and_then(Option::as_deref);
    let cmd = format_retry_command(app, data_dir, args, hash);
    if hash.is_some() {
        eprintln!("To approve and apply this plan, run:\n  {cmd}");
    } else {
        eprintln!("No dependency changes remain. To continue, run:\n  {cmd}");
    }
}

fn format_retry_command(
    app: &SetupApp,
    data_dir: Option<&Path>,
    args: &SetupArgs,
    hash: Option<&str>,
) -> String {
    let mut parts = vec!["lastdb".to_owned()];
    if let Some(dir) = data_dir {
        parts.push("--data-dir".to_owned());
        parts.push(shell_word(&dir.display().to_string()));
    }
    parts.push("setup".to_owned());
    if let Some(id) = Some(app.id.as_str())
        .filter(|id| !id.is_empty())
        .or(args.app.as_deref())
    {
        parts.push("--app".to_owned());
        parts.push(shell_word(id));
    }
    for excluded in &args.exclude_app {
        parts.push("--exclude-app".to_owned());
        parts.push(shell_word(excluded));
    }
    for (flag, value) in [
        ("--env", args.source.env.as_deref()),
        ("--channel", args.source.channel.as_deref()),
        ("--index", args.source.index.as_deref()),
        ("--trust-key", args.source.trust_key.as_deref()),
    ] {
        if let Some(value) = value {
            parts.push(flag.to_owned());
            parts.push(shell_word(value));
        }
    }
    if args.non_interactive {
        parts.push("--non-interactive".to_owned());
    }
    if let Some(hash) = hash {
        parts.push("--accept-dependency-plan".to_owned());
        parts.push(shell_word(hash));
    }
    parts.join(" ")
}

fn shell_word(value: &str) -> String {
    let plain = !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_./:=@".contains(&b));
    if plain {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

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
