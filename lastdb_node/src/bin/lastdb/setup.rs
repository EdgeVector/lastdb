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
    source: CatalogSource,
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
    managed::install_poll()?;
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

pub(crate) fn run(data_dir: Option<PathBuf>, args: SetupArgs) -> Result<(), String> {
    let mut result = json!({"schema_version":1, "ready":false, "database":null, "app":null});
    let mut stage = "home";
    let mut outcome = (|| {
        let home = lastdb_node::host::resolve_home(data_dir)?;
        result["home"] = json!(home);
        stage = "service";
        let (action, build) = super::upgrade::ensure_service(&home)?;
        result["database"] = json!({"state":"ready","action":action,"build":build});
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
    if args.json {
        println!("{result}");
    } else if outcome.is_ok() {
        println!(
            "LastDB is ready at {}",
            result["home"].as_str().unwrap_or_default()
        );
        if let Some(id) = args.app {
            println!("App {id} is ready.");
        }
        if result["database"]["action"].as_str() == Some("installed") {
            println!("Save your 24-word recovery phrase offline: lastdb identity recovery-phrase");
        }
        print_path_hint();
    }
    outcome
}

fn apply_pending_error(result: &mut Value, stage: &str, code: &str, pending: &Value) -> String {
    let state = pending
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("needs_dependency_approval");
    let plan = pending.get("plan").cloned().unwrap_or(Value::Null);
    let plan_hash = pending
        .get("accept_dependency_plan")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let (clean, retry) = match &plan_hash {
        Some(hash) => (
            format!("review the dependency plan and repeat with --accept-dependency-plan {hash}"),
            format!(
                "Review the dependency plan and repeat the setup command with --accept-dependency-plan {hash}."
            ),
        ),
        None => (
            "the accepted dependency plan does not match; nothing was changed".to_owned(),
            "Review the updated dependency plan and repeat the setup command with its --accept-dependency-plan hash."
                .to_owned(),
        ),
    };
    result["app"] = json!({
        "state": state,
        "plan": plan,
        "accept_dependency_plan": plan_hash,
    });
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
