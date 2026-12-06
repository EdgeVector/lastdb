//! Install instructions, atomic command links, and git source verification.

use std::collections::HashSet;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{str_err, ListEntry};

const fn default_timeout() -> u64 {
    30
}
fn default_exits() -> Vec<i32> {
    vec![0]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InstallStep {
    pub argv: Vec<String>,
    #[serde(default = "default_timeout")]
    pub timeout_s: u64,
    #[serde(default = "default_exits")]
    pub accept_exit: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InstallLink {
    pub source: String,
    pub command: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InstallPlan {
    #[serde(default, skip_deserializing)]
    pub uses: Vec<String>,
    #[serde(default)]
    pub prepare: Vec<InstallStep>,
    #[serde(default)]
    pub post_install: Vec<InstallStep>,
    /// Stops what `post_install` started. `lastdb app remove` runs the newest
    /// installed version's list before it deletes anything; see `remove`. An empty
    /// list is not serialized, so a plan without one keeps its consent hash.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uninstall: Vec<InstallStep>,
    pub probe: Vec<InstallStep>,
    pub links: Vec<InstallLink>,
    #[serde(default)]
    pub requires: Vec<String>,
}

fn relative(path: &str) -> Result<PathBuf, String> {
    let p = Path::new(path);
    if p.as_os_str().is_empty()
        || p.is_absolute()
        || !p.components().all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(format!(
            "install path must stay inside the source tree: {path}"
        ));
    }
    Ok(p.to_path_buf())
}

/// Read `source/lastdb-app.json` only when it is a regular non-symlink file inside `source`.
pub(super) fn read_manifest(source: &Path) -> Result<Vec<u8>, String> {
    let path = source.join("lastdb-app.json");
    let meta = fs::symlink_metadata(&path).map_err(str_err)?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err("source lastdb-app.json must be a regular file, not a symlink".into());
    }
    let canon_source = fs::canonicalize(source).map_err(str_err)?;
    let canon_manifest = fs::canonicalize(&path).map_err(str_err)?;
    if !canon_manifest.starts_with(&canon_source) {
        return Err("source lastdb-app.json escapes source tree".into());
    }
    fs::read(&path).map_err(str_err)
}

impl InstallPlan {
    pub(super) fn load(source: &Path, app: &str) -> Result<Self, String> {
        let raw = read_manifest(source)?;
        let val: serde_json::Value = serde_json::from_slice(&raw).map_err(str_err)?;
        if val["app_id"].as_str() != Some(app) {
            return Err("source manifest app_id differs from signed listing".into());
        }
        let mut plan: Self = serde_json::from_value(val["install"].clone())
            .map_err(|e| format!("app needs an install manifest: {e}"))?;
        let uses = val
            .get("uses")
            .cloned()
            .unwrap_or_else(|| serde_json::json!([]));
        plan.uses = serde_json::from_value(uses)
            .map_err(|_| "manifest uses must be an array of strings")?;
        if plan.probe.is_empty() || plan.links.is_empty() {
            return Err("install needs links and at least one probe".into());
        }
        let mut commands = HashSet::new();
        for l in &plan.links {
            relative(&l.source)?;
            plain_command_name(&l.command)?;
            if super::reserved::is_reserved_command(&l.command) {
                return Err(format!(
                    "app link '{}' uses a reserved system or LastDB command name",
                    l.command
                ));
            }
            let ok_chars = l
                .command
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b));
            if !ok_chars || !commands.insert(&l.command) {
                return Err("invalid or duplicate install command".into());
            }
        }
        for s in plan
            .prepare
            .iter()
            .chain(&plan.post_install)
            .chain(&plan.uninstall)
            .chain(&plan.probe)
        {
            if s.argv.is_empty()
                || s.argv[0].is_empty()
                || !(1..=600).contains(&s.timeout_s)
                || s.accept_exit.is_empty()
            {
                return Err("invalid install step or timeout (1..600 seconds)".into());
            }
        }
        if !plan.requires.iter().all(|a| super::valid_app_id(a)) {
            return Err("invalid required app".into());
        }
        Ok(plan)
    }

    /// The owner consents to the install steps. The LastDB access a listing
    /// declares is not part of the consent: declaring it is the permission,
    /// and nobody approves it.
    pub(super) fn consent_hash(&self) -> Result<String, String> {
        let val = serde_json::to_value(self).map_err(str_err)?;
        let bytes = app_identity_crypto::canonicalize(&val).map_err(str_err)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

fn bin_link_path(bin: &Path, command: &str) -> Result<PathBuf, String> {
    let p = bin.join(command);
    if p.symlink_metadata()
        .is_ok_and(|m| !m.file_type().is_symlink())
    {
        return Err(format!(
            "refusing to replace a regular file: {}",
            p.display()
        ));
    }
    Ok(p)
}

pub(super) fn bin_root() -> Result<PathBuf, String> {
    let home = std::env::var_os("HOME").ok_or("HOME is required")?;
    Ok(PathBuf::from(home).join(".local/bin"))
}

fn plain_command_name(command: &str) -> Result<(), String> {
    if command.is_empty()
        || command.len() > 64
        || command.contains('/')
        || command.starts_with('.')
        || command.starts_with('-')
    {
        return Err(format!(
            "command '{command}' is not a plain file name of at most 64 bytes"
        ));
    }
    Ok(())
}

pub(super) fn validate_sources(source: &Path, plan: &InstallPlan) -> Result<(), String> {
    let source = fs::canonicalize(source).map_err(str_err)?;
    for link in &plan.links {
        plain_command_name(&link.command)?;
        if super::reserved::is_reserved_command(&link.command) {
            return Err(format!(
                "app link '{}' uses a reserved system or LastDB command name",
                link.command
            ));
        }
        let path = fs::canonicalize(source.join(relative(&link.source)?))
            .map_err(|error| format!("install command source '{}': {error}", link.source))?;
        if !path.starts_with(&source) || !path.is_file() {
            return Err("app command escapes source tree".into());
        }
    }
    Ok(())
}

pub(super) fn flip(link: &Path, target: &Path) -> Result<(), String> {
    let mut tmp_os = link.as_os_str().to_os_string();
    tmp_os.push(format!(".new-{}", std::process::id()));
    let tmp = PathBuf::from(tmp_os);
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, &tmp).map_err(str_err)?;
    #[cfg(not(unix))]
    return Err("managed app links require a Unix host".into());
    fs::rename(&tmp, link).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        e.to_string()
    })
}

/// Where a command link points. An app that declares LastDB access is started
/// by the launcher, so its links point at the `lastdb` command, which runs
/// the app restricted when it is called under the app's command name.
fn link_target(src: &Path, bin: &Path, link: &InstallLink, restricted: bool) -> PathBuf {
    if restricted {
        bin.join("lastdb")
    } else {
        src.join(&link.source)
    }
}

/// A restricted app enters through the installed `lastdb` launcher. Resolve it
/// before writing a command link so a fresh home cannot receive a broken link.
fn validate_launcher_target(bin: &Path) -> Result<(), String> {
    let launcher = bin.join("lastdb");
    let target = fs::canonicalize(&launcher).map_err(|error| {
        format!(
            "restricted app commands require an installed launcher at {}: {error}",
            launcher.display()
        )
    })?;
    let metadata = fs::metadata(&target).map_err(str_err)?;
    if !metadata.is_file() {
        return Err(format!(
            "restricted app launcher must resolve to a file: {}",
            target.display()
        ));
    }
    #[cfg(unix)]
    if metadata.permissions().mode() & 0o111 == 0 {
        return Err(format!(
            "restricted app launcher is not executable: {}",
            target.display()
        ));
    }
    Ok(())
}

pub(super) fn install(
    root: &Path,
    plan: &InstallPlan,
    restricted: bool,
    owned: &HashSet<String>,
) -> Result<(), String> {
    let (src, bin) = (root.join("current/source"), bin_root()?);
    validate_sources(&src, plan)?;
    fs::create_dir_all(&bin).map_err(str_err)?;
    if restricted {
        validate_launcher_target(&bin)?;
    }
    for l in &plan.links {
        super::command_names::ensure_replaceable(&bin, root, &l.command, owned)?;
        flip(
            &bin_link_path(&bin, &l.command)?,
            &link_target(&src, &bin, l, restricted),
        )?;
    }
    Ok(())
}

pub(super) fn verify(root: &Path, plan: &InstallPlan, restricted: bool) -> Result<(), String> {
    let (src, bin) = (root.join("current/source"), bin_root()?);
    validate_sources(&src, plan)?;
    if restricted {
        validate_launcher_target(&bin)?;
    }
    for l in &plan.links {
        if fs::read_link(bin.join(&l.command)).map_err(str_err)?
            != link_target(&src, &bin, l, restricted)
        {
            return Err(format!("command link drift: {}", l.command));
        }
    }
    Ok(())
}

pub(super) fn snapshot(plan: &InstallPlan) -> Result<Vec<(PathBuf, Option<PathBuf>)>, String> {
    let bin = bin_root()?;
    let mut out = Vec::with_capacity(plan.links.len());
    for l in &plan.links {
        let p = bin_link_path(&bin, &l.command)?;
        out.push((p.clone(), fs::read_link(&p).ok()));
    }
    Ok(out)
}

pub(super) fn restore(snapshot: &[(PathBuf, Option<PathBuf>)]) -> Result<(), String> {
    for (path, target) in snapshot {
        if let Some(t) = target {
            flip(path, t)?;
        } else if path.symlink_metadata().is_ok() {
            fs::remove_file(path).map_err(str_err)?;
        }
    }
    Ok(())
}

fn git_ok(dir: &Path, args: &[&str]) -> Result<String, String> {
    let out = super::reserved::safe_git_command()
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .map_err(str_err)?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        Err(format!("git {} failed", args[0]))
    }
}

pub(super) fn fetch_source(checkout: &Path, resolution: &super::Resolution) -> Result<(), String> {
    if super::managed_tarball::fetch_and_unpack(checkout, resolution)? {
        return Ok(());
    }
    clone_source(checkout, &resolution.entry)
}

pub(super) fn clone_source(checkout: &Path, entry: &ListEntry) -> Result<(), String> {
    if entry.sha.len() != 40 || !entry.sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "compat row sha '{}' is not a git commit",
            entry.sha
        ));
    }
    let mut c = super::reserved::safe_git_command();
    c.env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::from(std::io::stderr()))
        .args(["clone", "--quiet", "--no-checkout", &entry.source])
        .arg(checkout);
    let st = c
        .status()
        .map_err(|e| format!("failed to run git clone: {e}"))?;
    if !st.success() {
        return Err(format!(
            "git clone failed for app '{}' from {}",
            entry.app_id, entry.source
        ));
    }
    if git_ok(checkout, &["checkout", "--quiet", "--detach", &entry.sha]).is_err() {
        return Err(format!(
            "git checkout {} failed for app '{}': the proved commit is not in {}",
            entry.sha, entry.app_id, entry.source
        ));
    }
    let head = git_ok(checkout, &["rev-parse", "HEAD"])
        .map_err(|e| format!("failed to run git rev-parse: {e}"))?;
    if head != entry.sha {
        return Err(format!(
            "checkout HEAD is {head} but the proved commit is {}",
            entry.sha
        ));
    }
    Ok(())
}

pub(super) fn verify_git_source(source: &Path, expected_sha: &str) -> Result<(), String> {
    if source.join(".git").exists() {
        if git_ok(source, &["rev-parse", "HEAD"]).ok().as_deref() != Some(expected_sha) {
            return Err("installed source commit drift".into());
        }
        git_ok(source, &["diff", "--quiet", "HEAD", "--"])
            .map(|_| ())
            .map_err(|_| "installed tracked source changed".into())
    } else {
        super::managed_tarball::verify_tarball_source(source, expected_sha)
    }
}

pub(super) fn prune(root: &Path) -> Result<(), String> {
    let cur = fs::canonicalize(root.join("current")).ok();
    let prev = fs::canonicalize(root.join("previous")).ok();
    let mut versions = Vec::new();
    for e in fs::read_dir(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)? {
        let p = e.map_err(str_err)?.path();
        if let Ok(r) = super::managed::receipt(&p) {
            versions.push((r.installed_at, p));
        }
    }
    versions.sort_by(|a, b| b.0.cmp(&a.0));
    let keep = |p: &Path| cur.as_deref() == Some(p) || prev.as_deref() == Some(p);
    for (_, p) in versions.into_iter().filter(|(_, p)| !keep(p)).skip(1) {
        fs::remove_dir_all(p).map_err(str_err)?;
    }
    Ok(())
}
