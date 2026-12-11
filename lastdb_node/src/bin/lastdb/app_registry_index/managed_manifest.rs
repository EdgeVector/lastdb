//! Install instructions, atomic command links, and git source verification.

use std::collections::HashSet;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use lastdb_api::local::{AppInstall, AppManifest};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::{str_err, ListEntry};

pub(super) use lastdb_api::local::{InstallLink, InstallStep};

/// The install plan the owner consents to: the manifest's `install` block and the
/// app ids whose commands the app runs (`uses`).
#[derive(Debug, Clone)]
pub(crate) struct InstallPlan {
    pub uses: Vec<String>,
    pub install: AppInstall,
}

impl std::ops::Deref for InstallPlan {
    type Target = AppInstall;
    fn deref(&self) -> &AppInstall {
        &self.install
    }
}

impl Serialize for InstallPlan {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ConsentView {
            uses: &self.uses,
            install: &self.install,
        }
        .serialize(serializer)
    }
}

/// Print the install steps, followers and links for install consent.
pub(crate) fn print_install_steps(install: &AppInstall) {
    for (phase, steps) in [
        ("prepare", &install.prepare),
        ("post_install", &install.post_install),
        ("probe", &install.probe),
    ] {
        for step in steps {
            let cmd = step.argv.join(" ");
            if !cmd.is_empty() {
                eprintln!("    {phase}: {cmd}");
            }
        }
    }
    super::background::print_background(install);
    let shown: Vec<String> = install
        .links
        .iter()
        .map(|link| format!("{} -> {}", link.command, link.source))
        .collect();
    if !shown.is_empty() {
        eprintln!("    links: {}", shown.join(", "));
    }
}

/// Print the `install` object of a dependency plan document (an [`InstallPlan`] as JSON).
pub(crate) fn print_install_document(install: &serde_json::Value) {
    let mut install = install.clone();
    if let Some(object) = install.as_object_mut() {
        object.remove("uses");
    }
    if let Ok(install) = serde_json::from_value::<AppInstall>(install) {
        print_install_steps(&install);
    }
}

/// The serialized form the consent hash covers.
#[derive(Serialize)]
struct ConsentView<'a> {
    uses: &'a [String],
    #[serde(flatten)]
    install: &'a AppInstall,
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
pub(crate) fn read_manifest(source: &Path) -> Result<Vec<u8>, String> {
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

/// Read and parse `source/lastdb-app.json` as the closed app manifest.
pub(crate) fn load_manifest(source: &Path) -> Result<AppManifest, String> {
    parse_manifest(&read_manifest(source)?)
}

/// Parse manifest bytes as the closed app manifest. Unknown keys are refused.
pub(crate) fn parse_manifest(raw: &[u8]) -> Result<AppManifest, String> {
    let manifest: AppManifest =
        serde_json::from_slice(raw).map_err(|e| format!("invalid lastdb-app.json: {e}"))?;
    if manifest.app_api_version != lastdb_api::APP_API_VERSION {
        return Err(format!(
            "lastdb-app.json app_api_version {} is not {}",
            manifest.app_api_version,
            lastdb_api::APP_API_VERSION
        ));
    }
    Ok(manifest)
}

impl InstallPlan {
    pub(super) fn load(source: &Path, app: &str) -> Result<Self, String> {
        let manifest = load_manifest(source)?;
        if manifest.app_id != app {
            return Err("source manifest app_id differs from signed listing".into());
        }
        let plan = Self {
            uses: manifest.uses,
            install: manifest.install,
        };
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
            if !ok_chars || !commands.insert(l.command.to_ascii_lowercase()) {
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
        super::background::validate(&plan.background, &commands)?;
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
    let use_launcher = restricted || validate_launcher_target(&bin).is_ok();
    for l in &plan.links {
        super::command_names::ensure_replaceable(&bin, root, &l.command, owned)?;
        flip(
            &bin_link_path(&bin, &l.command)?,
            &link_target(&src, &bin, l, use_launcher),
        )?;
    }
    Ok(())
}

pub(super) fn verify(
    root: &Path,
    plan: &InstallPlan,
    restricted: bool,
    verify_links: bool,
) -> Result<(), String> {
    let (src, bin) = (root.join("current/source"), bin_root()?);
    validate_sources(&src, plan)?;
    if !verify_links {
        return Ok(());
    }
    if restricted {
        validate_launcher_target(&bin)?;
    }
    for l in &plan.links {
        let actual = fs::read_link(bin.join(&l.command)).map_err(str_err)?;
        let launcher = link_target(&src, &bin, l, true);
        let ok = if restricted {
            actual == launcher
        } else {
            actual == launcher || actual == link_target(&src, &bin, l, false)
        };
        if !ok {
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
    const DIFF: &[&str] = &[
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--quiet",
        "HEAD",
        "--",
    ];
    if git_ok(source, &["rev-parse", "HEAD"]).ok().as_deref() != Some(expected_sha) {
        return Err("installed source commit drift".into());
    }
    git_ok(source, DIFF)
        .map(|_| ())
        .map_err(|_| "installed tracked source changed".into())
}
