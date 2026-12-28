//! MCP access to installed apps. Discovery stays local. Commands go through the
//! same launcher as the CLI, in a separate process with its own socket binding.

use crate::app_registry_index::{
    dependency_state, launch, managed,
    managed_manifest::{load_manifest, InstallPlan, InstallPlanExt as _},
    skills, str_err,
};
use lastdb_api::cli::app_local::{AppSkillJson, AppSkillShowJson};
use rustix::process::{kill_process_group, Pid, Signal};
use serde::{Deserialize, Serialize};
use std::io;
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use super::Document;

const OUTPUT_LIMIT: usize = 64 * 1024;
const RUN_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn tools() -> Result<Vec<Document>, String> {
    super::definitions(include_str!("apps.json"))
}

#[derive(Serialize)]
struct InstalledApp<'a> {
    app_id: String,
    app_version: String,
    sha: String,
    commands: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    command_error: Option<String>,
    skills: &'a [AppSkillJson],
}

#[derive(Serialize)]
struct CommandResult {
    success: bool,
    exit_code: Option<i32>,
    stdout: String,
    stderr: String,
    stdout_truncated: bool,
    stderr_truncated: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SkillArgs {
    app_id: String,
    skill: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunArgs {
    app_id: String,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    stdin: String,
    database: Option<String>,
}

pub(super) fn call(
    home: &Path,
    name: &str,
    args: &Document,
    allow_apps: bool,
) -> Result<Document, String> {
    match name {
        "apps_list" if args.as_object().is_some_and(serde_json::Map::is_empty) => list(),
        "apps_list" => Err("apps_list takes no arguments".into()),
        "app_skill" => skill(&SkillArgs::deserialize(args).map_err(str_err)?),
        "app_run" => {
            let request = RunArgs::deserialize(args).map_err(str_err)?;
            crate::block_on("app_run", run(home, &request, allow_apps))
        }
        _ => Err(format!("unknown app tool '{name}'")),
    }
}

fn list() -> Result<Document, String> {
    // Skill discovery deliberately omits apps without skills. Start from all
    // active receipts and join only summaries verified for the same release.
    let summaries = skills::discover()?;
    let mut apps = Vec::new();
    for (id, receipt) in dependency_state::installed_quiet()? {
        if receipt.inactive {
            continue;
        }
        let skills = summaries
            .iter()
            .find(|s| s.app_id == id && s.sha == receipt.sha)
            .map_or(&[][..], |s| s.skills.as_slice());
        let source = managed::app_root(&id)?.join("current/source");
        let (commands, command_error) = match InstallPlan::load(&source, &id) {
            Ok(plan) => (
                plan.install
                    .links
                    .into_iter()
                    .map(|link| link.command)
                    .collect(),
                None,
            ),
            Err(error) => (Vec::new(), Some(error)),
        };
        apps.push(InstalledApp {
            app_id: id,
            app_version: receipt.app_version,
            sha: receipt.sha,
            commands,
            command_error,
            skills,
        });
    }
    serde_json::to_value(std::collections::BTreeMap::from([("apps", apps)])).map_err(str_err)
}

fn skill(args: &SkillArgs) -> Result<Document, String> {
    let (receipt, _, skills) = skills::installed(&args.app_id)?;
    if receipt.inactive {
        return Err(format!("app '{}' is inactive", args.app_id));
    }
    let entry = skills
        .into_iter()
        .find(|entry| entry.details.name == args.skill)
        .ok_or_else(|| {
            format!(
                "app '{}' has no installed skill '{}'",
                args.app_id, args.skill
            )
        })?;
    serde_json::to_value(AppSkillShowJson {
        app_id: receipt.app_id,
        app_version: receipt.app_version,
        sha: receipt.sha,
        skill: entry.details,
        markdown: entry.markdown,
        directory: None,
    })
    .map_err(str_err)
}

fn launcher(home: &Path, args: &RunArgs, allow_apps: bool) -> Result<Command, String> {
    let app = launch::resolve(&args.app_id, &args.command)?;
    if app.receipt.inactive || app.receipt.app_id != args.app_id {
        return Err("app has no matching active install receipt".into());
    }

    let pin = format!("{}@{}", args.app_id, app.receipt.sha);
    let env_apps = std::env::var("LASTDB_MCP_APPS").unwrap_or_default();
    let approved = if env_apps.is_empty() {
        allow_apps
    } else {
        env_apps.split(',').any(|allowed| allowed == pin)
    };
    if !app.receipt.is_pinned() || !approved {
        return Err("App revision not approved for MCP output capture".into());
    }
    let source = managed::app_root(&args.app_id)?.join("current/source");
    let manifest = load_manifest(&source).map_err(|_| "Cannot verify app access")?;
    if manifest.app_id != args.app_id
        || !manifest.uses.is_empty()
        || manifest
            .access
            .extensions
            .0
            .iter()
            .any(|ext| ext == "app_bind")
        || manifest
            .schemas
            .iter()
            .flat_map(|schema| schema.fields.values())
            .flat_map(|field| &field.classifications)
            .any(|tag| tag.trim().eq_ignore_ascii_case("secret"))
    {
        return Err("App access is incompatible with MCP output capture".into());
    }
    let client = crate::uds_client::Client::owner(home).for_mcp();
    let mut policy = super::policy::Policy::new(&client);
    let database = args.database.clone().map(lastdb_api::DatabaseName);
    policy.grants(database.as_ref(), &manifest.access.read)?;
    policy.grants(database.as_ref(), &manifest.access.write)?;

    // Keep the invoking agent's credentials, bound sockets and sandbox
    // overrides out of the app environment. The launcher sets the app grant.
    let mut cmd = Command::new(std::env::current_exe().map_err(str_err)?);
    cmd.as_std_mut().arg0("lastdb");
    cmd.env_clear();
    cmd.env("LASTDB_MCP_EXPECTED_APP", pin);
    for key in [
        "HOME",
        "PATH",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "TZ",
        "LASTDB_APPS_ROOT",
    ] {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    cmd.arg("--data-dir").arg(home);
    if let Some(database) = &args.database {
        if database.trim().is_empty() {
            return Err("database must be a name or ID".into());
        }
        cmd.arg(format!("--db={database}"));
    }
    cmd.args(["app", "run", "--"])
        .arg(&args.app_id)
        .arg(&args.command)
        .args(&args.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);
    Ok(cmd)
}

async fn run(home: &Path, args: &RunArgs, allow_apps: bool) -> Result<Document, String> {
    let mut child = launcher(home, args, allow_apps)?.spawn().map_err(str_err)?;
    let error = match timeout(RUN_TIMEOUT, communicate(&mut child, &args.stdin)).await {
        Ok(Ok(result)) => return serde_json::to_value(result).map_err(str_err),
        Ok(Err(error)) => format!("app command I/O failed: {error}"),
        Err(_) => "app command exceeded 30 seconds".to_owned(),
    };
    // communicate waits only after EOF, so the process group leader remains
    // ours even if it exited while a descendant held the pipes open.
    if let Some(pid) = child.id().and_then(|id| Pid::from_raw(id as i32)) {
        let _ = kill_process_group(pid, Signal::KILL);
    }
    let _ = timeout(Duration::from_secs(2), child.kill()).await;
    Err(format!("{error}. Check for changes before retrying."))
}

async fn communicate(child: &mut Child, input: &str) -> io::Result<CommandResult> {
    let (Some(mut stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        return Err(io::Error::other("could not open app pipes"));
    };
    let send = async move {
        match stdin.write_all(input.as_bytes()).await {
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(()),
            result => result,
        }
    };
    let ((), (stdout, out_cut), (stderr, err_cut)) =
        tokio::try_join!(send, capture(stdout), capture(stderr))?;
    let status = child.wait().await?;
    Ok(CommandResult {
        success: status.success(),
        exit_code: status.code(),
        stdout,
        stderr,
        stdout_truncated: out_cut,
        stderr_truncated: err_cut,
    })
}

async fn capture(mut stream: impl AsyncRead + Unpin) -> io::Result<(String, bool)> {
    let mut bytes = Vec::new();
    let mut buf = [0; 8192];
    let mut truncated = false;
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        // Continue draining past the limit so a full pipe never blocks exit.
        let keep = n.min(OUTPUT_LIMIT - bytes.len());
        bytes.extend_from_slice(&buf[..keep]);
        truncated |= keep < n;
    }
    Ok((String::from_utf8_lossy(&bytes).into_owned(), truncated))
}
