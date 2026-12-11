//! The names of the macOS LaunchAgents that one LastDB home owns, and the check that stops a
//! second home from taking over the jobs of the first.
//!
//! launchd labels are global for one user. The default home (`~/.lastdb`) keeps the labels it
//! has always had. Any other home gets the same labels plus a short suffix made from its path,
//! so two homes on one user never share a job. A home that already runs a job under the
//! unsuffixed label keeps it. Before a job is loaded, a label that launchd already holds for
//! another plist or another home is refused unless `--replace-existing-jobs` is given.

use clap::Args;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) const DAEMON_BASE: &str = "com.edgevector.lastdbd";
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) const REGISTRY_BASE: &str = "com.edgevector.lastdb-app-registry";

static REPLACE: AtomicBool = AtomicBool::new(false);

/// The override flag of `lastdb setup` and `lastdb service install`.
#[derive(Args, Debug, Clone, Default)]
pub(crate) struct ReplaceArgs {
    /// Replace a launchd job that another home already runs under the same label (macOS).
    /// Without it, setup refuses and names the job.
    #[arg(long)]
    replace_existing_jobs: bool,
}

impl ReplaceArgs {
    pub(crate) fn apply(&self) {
        REPLACE.store(self.replace_existing_jobs, Ordering::SeqCst);
    }
}

/// The path with symlinks resolved. Missing trailing parts stay as written, so the result
/// is the same before and after the folder exists.
pub(crate) fn canon(path: &Path) -> PathBuf {
    let mut rest = Vec::new();
    let mut base = path;
    loop {
        if let Ok(real) = std::fs::canonicalize(base) {
            return rest.iter().rev().fold(real, |acc, part| acc.join(part));
        }
        match (base.parent(), base.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name);
                base = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

fn user_home() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// Whether `home` is the default home, `~/.lastdb`, of the current user.
pub(crate) fn is_default_home(home: &Path) -> bool {
    user_home().is_some_and(|h| canon(&h.join(".lastdb")) == canon(home))
}

/// The label suffix of a non-default home: `-` and 8 hex digits of its canonical path.
fn suffix_of(home: &Path) -> String {
    let digest = Sha256::digest(canon(home).as_os_str().as_encoded_bytes());
    let hex: String = digest.iter().take(4).map(|b| format!("{b:02x}")).collect();
    format!("-{hex}")
}

pub(crate) fn plist_path(label: &str) -> Option<PathBuf> {
    Some(
        user_home()?
            .join("Library/LaunchAgents")
            .join(format!("{label}.plist")),
    )
}

/// The label that `home` uses for the job `base`. The default home uses `base`. A home that
/// already runs a job under `base` keeps it, so an upgrade never renames a job. Every other
/// home gets `base` plus its own suffix.
pub(crate) fn label_for(base: &str, home: &Path) -> String {
    if is_default_home(home) || serves(base, home) {
        return base.to_owned();
    }
    format!("{base}{}", suffix_of(home))
}

/// The part of `label` after `base` (empty for the unsuffixed label).
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn suffix_after(base: &str, label: &str) -> String {
    label.strip_prefix(base).unwrap_or_default().to_owned()
}

/// What launchd or the plist file says about a job.
struct Job {
    plist: Option<PathBuf>,
    home: Option<PathBuf>,
}

fn run(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

fn domain() -> String {
    format!("gui/{}", rustix::process::getuid().as_raw())
}

fn loaded_job(label: &str) -> Option<Job> {
    let text = run(
        "/bin/launchctl",
        &["print", &format!("{}/{label}", domain())],
    )?;
    let find = |key: &str| {
        text.lines()
            .find_map(|l| l.trim().strip_prefix(key))
            .map(|v| PathBuf::from(v.trim()))
    };
    Some(Job {
        plist: find("path = "),
        home: find("LASTDB_HOME => "),
    })
}

fn file_job(label: &str) -> Option<Job> {
    let plist = plist_path(label)?;
    plist.exists().then_some(())?;
    let text = plist.to_str()?;
    let home = run(
        "/usr/libexec/PlistBuddy",
        &["-c", "Print :EnvironmentVariables:LASTDB_HOME", text],
    )
    .map(|h| PathBuf::from(h.trim()));
    Some(Job {
        plist: Some(plist),
        home,
    })
}

fn serves(label: &str, home: &Path) -> bool {
    cfg!(target_os = "macos")
        && [loaded_job(label), file_job(label)]
            .into_iter()
            .flatten()
            .any(|job| job.home.is_some_and(|h| canon(&h) == canon(home)))
}

fn describe(job: &Job) -> String {
    let plist = job
        .plist
        .as_ref()
        .map_or("unknown".into(), |p| p.display().to_string());
    let home = job
        .home
        .as_ref()
        .map_or("an unknown home".into(), |h| h.display().to_string());
    format!("loaded from {plist}, serving {home}")
}

/// The job that already holds `label` and is not the job of `plist` for `home`.
fn conflict(label: &str, plist: &Path, home: &Path) -> Option<Job> {
    let other_home = |job: &Job| job.home.as_ref().is_some_and(|h| canon(h) != canon(home));
    if let Some(job) = loaded_job(label) {
        let other_plist = job.plist.as_ref().is_some_and(|p| canon(p) != canon(plist));
        return (other_plist || other_home(&job)).then_some(job);
    }
    file_job(label).filter(other_home)
}

/// Refuse to load `label` from `plist` for `home` when it already belongs to another plist or
/// another home. With `--replace-existing-jobs` the old job is unloaded instead.
pub(crate) fn enforce(label: &str, plist: &Path, home: &Path) -> Result<(), String> {
    if !cfg!(target_os = "macos") {
        return Ok(());
    }
    let Some(job) = conflict(label, plist, home) else {
        return Ok(());
    };
    if REPLACE.load(Ordering::SeqCst) {
        let _ = run(
            "/bin/launchctl",
            &["bootout", &format!("{}/{label}", domain())],
        );
        return Ok(());
    }
    Err(format!(
        "the launchd job {label} already exists ({}). Setting up {} would take it over. \
         Use that home, choose a different --data-dir (a separate home gets its own job names), \
         stop that job with `launchctl bootout {}/{label}`, or repeat with --replace-existing-jobs to replace it.",
        describe(&job),
        home.display(),
        domain()
    ))
}
