//! Machine-readable first use. App identity, installation and checks belong to the registry.
use super::app_registry_index::{key_reads, managed};
use super::cli_defs::CatalogSource;
use clap::Args;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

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
) -> Result<Value, String> {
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
    let mut outcome = (|| {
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
            result["app"] = setup_app(
                &home,
                &id,
                &args.source,
                &args.exclude_app,
                args.accept_dependency_plan.as_deref(),
            )?;
        }
        Ok::<(), String>(())
    })();
    let mut is_pending_plan = false;
    match &mut outcome {
        Ok(()) => result["ready"] = json!(true),
        Err(detail) => {
            let code = match stage {
                "home" => "home_unavailable",
                "service" => "service_unavailable",
                _ => "app_unavailable",
            };
            if let Some(pending) = super::app_cmds::pending_dependency_error(detail) {
                *detail = apply_pending_error(&mut result, stage, code, &pending);
                is_pending_plan = true;
            } else {
                result["error"] = json!({
                    "stage": stage,
                    "code": code,
                    "detail": detail.as_str(),
                    "retry": "Resolve the reported error and repeat the same setup command."
                });
            }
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
    } else if is_pending_plan {
        if installed_db {
            eprintln!("Save your 24-word recovery phrase offline: lastdb identity recovery-phrase");
        }
        print_pending_dependency_plan(&result["app"], explicit_data_dir.as_deref(), args);
    } else if installed_db {
        eprintln!("Save your 24-word recovery phrase offline: lastdb identity recovery-phrase");
    }
    outcome
}

const PHRASE_WARNING: &str = "WARNING: Your 24-word recovery phrase was not shown or confirmed. It is the only way to restore your LastDB Cloud backup on a new machine. Save it now: lastdb identity recovery-phrase";

fn plan_has_dependency_changes(plan: &Value) -> bool {
    plan.get("changes")
        .and_then(Value::as_array)
        .is_some_and(|changes| {
            changes
                .iter()
                .any(|change| change["dependency"].as_bool() == Some(true))
        })
}

fn fallback_plan_hash(plan: &Value) -> Option<&str> {
    if plan_has_dependency_changes(plan) {
        plan.get("plan_hash").and_then(Value::as_str)
    } else {
        None
    }
}

fn apply_pending_error(result: &mut Value, stage: &str, code: &str, pending: &Value) -> String {
    let state = pending
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("needs_dependency_approval");
    let plan = pending.get("plan").cloned().unwrap_or(Value::Null);
    let has_dep_changes = plan_has_dependency_changes(&plan);
    let plan_hash = pending
        .get("accept_dependency_plan")
        .and_then(Value::as_str)
        .or_else(|| fallback_plan_hash(&plan))
        .map(str::to_owned);
    let (clean, retry) = match (state, plan_hash.as_deref()) {
        ("dependency_plan_changed", Some(hash)) => (
            format!(
                "the accepted dependency plan does not match; review the updated dependency plan and repeat with --accept-dependency-plan {hash}"
            ),
            format!(
                "Review the updated dependency plan and repeat the setup command with --accept-dependency-plan {hash}."
            ),
        ),
        ("dependency_plan_changed", None) if !has_dep_changes => (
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
    let mut app = json!({
        "state": state,
        "plan": plan,
        "accept_dependency_plan": plan_hash,
    });
    if let Some(id) = result["app"].get("id").cloned() {
        app["id"] = id;
    }
    result["app"] = app;
    result["error"] = json!({
        "stage": stage,
        "code": code,
        "state": state,
        "detail": clean,
        "retry": retry,
        "plan": plan,
        "accept_dependency_plan": plan_hash,
    });
    clean
}

fn print_pending_dependency_plan(app_state: &Value, data_dir: Option<&Path>, args: &SetupArgs) {
    let state = app_state
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("needs_dependency_approval");
    if state == "dependency_plan_changed" {
        eprintln!("The accepted dependency plan no longer matches. Updated dependency plan:");
    } else {
        eprintln!("Dependency plan requires approval:");
    }
    let plan = &app_state["plan"];
    if let Some(changes) = plan.get("changes").and_then(Value::as_array) {
        for change in changes {
            let app = change["app"].as_str().unwrap_or("?");
            let role = if change["dependency"].as_bool() == Some(true) {
                " (dependency)"
            } else {
                ""
            };
            let from = change["from"].as_str().unwrap_or("not installed");
            let to = change["to"].as_str().unwrap_or("?");
            let channel = change["channel"].as_str().unwrap_or("?");
            let sha = change["sha"].as_str().unwrap_or("?");
            let publisher = change["publisher"].as_str().unwrap_or("?");
            eprintln!("  {app}{role}: {from} -> {to} ({channel}, sha {sha})");
            eprintln!("    publisher: {publisher}");
            print_install_steps(&change["install"]);
        }
    }
    let hash = app_state
        .get("accept_dependency_plan")
        .and_then(Value::as_str)
        .or_else(|| fallback_plan_hash(plan));
    let cmd = format_retry_command(app_state, data_dir, args, hash);
    if hash.is_some() {
        eprintln!("To approve and apply this plan, run:\n  {cmd}");
    } else {
        eprintln!("No dependency changes remain. To continue, run:\n  {cmd}");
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

fn format_retry_command(
    app_state: &Value,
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
    if let Some(id) = app_state
        .get("id")
        .and_then(Value::as_str)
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
