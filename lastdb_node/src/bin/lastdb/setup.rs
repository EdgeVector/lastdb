//! Machine-readable first use. App identity, installation and checks belong to the registry.
use super::app_registry_index::{key_reads, managed};
use super::cli_defs::CatalogSource;
use clap::Args;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[derive(Args, Debug)]
pub(crate) struct SetupArgs {
    /// Install this compatible registry app and accept its listed install steps.
    #[arg(long, value_name = "ID")]
    app: Option<String>,
    /// Explicit automation mode. Setup always runs without prompting.
    #[arg(long)]
    non_interactive: bool,
    /// Print one result object to stdout, including the failed stage on error.
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    source: CatalogSource,
}

fn setup_app(home: &Path, id: &str, source: &CatalogSource) -> Result<Value, String> {
    let root = managed::app_root(id)?;
    super::app_cmds::pin_app_env(home, source.env.as_deref())?;
    super::app_cmds::install_selected(home, (true, None), false, &[id.to_owned()], source)?;
    managed::install_poll()?;
    let _lock = managed::lock(&root)?;
    let receipt = managed::receipt(&root.join("current"))?;
    if receipt.inactive {
        return Err(format!("{id} is inactive"));
    }
    managed::verify(&root, Some(home), &receipt)?;
    key_reads::check(&root, home, &receipt)?;
    Ok(json!({"id":id, "state":"ready", "revision":receipt.sha, "channel":receipt.channel}))
}

pub(crate) fn run(data_dir: Option<PathBuf>, args: SetupArgs) -> Result<(), String> {
    let mut result = json!({"schema_version":1, "ready":false, "database":null, "app":null});
    let mut stage = "home";
    let outcome = (|| {
        let home = lastdb_node::host::resolve_home(data_dir)?;
        result["home"] = json!(home);
        stage = "service";
        let (action, build) = super::upgrade::ensure_service(&home)?;
        result["database"] = json!({"state":"ready","action":action,"build":build});
        if let Some(id) = args.app.as_deref() {
            stage = "app";
            result["app"] = json!({"id":id,"state":"unverified"});
            result["app"] = setup_app(&home, id, &args.source)?;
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
                "detail": detail,
                "retry": "Resolve the reported error and repeat the same setup command."
            });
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
    }
    outcome
}
