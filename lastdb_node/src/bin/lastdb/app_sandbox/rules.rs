//! macOS Seatbelt SBPL rule generation for `app_sandbox`.

use std::path::{Path, PathBuf};

use super::paths::{canonical_path, quote, regex_escape_path, user_home_dirs};
use super::{default_user_lastdb_homes, is_external_socket, SandboxSpec};

pub(super) fn build_rules(
    spec: &SandboxSpec<'_>,
    home: &Path,
    app_data: &Path,
    apps_root: &Path,
) -> Result<Vec<String>, String> {
    let socket = spec
        .socket
        .map(canonical_path)
        .filter(|sock| is_external_socket(home, sock));
    let mut rules = vec![
        "(version 1)".to_owned(),
        "(allow default)".to_owned(),
        "(deny job-creation)".to_owned(),
    ];
    append_home_rules(&mut rules, home, apps_root)?;
    append_persistence_rules(&mut rules)?;
    append_socket_rules(&mut rules, spec, home, socket.as_deref(), apps_root)?;
    append_apps_rules(&mut rules, spec, home, apps_root, app_data)?;
    Ok(rules)
}

fn append_home_rules(rules: &mut Vec<String>, home: &Path, apps_root: &Path) -> Result<(), String> {
    append_single_home_rules(rules, home)?;
    for default_home in default_user_lastdb_homes() {
        if default_home != home && !apps_root.starts_with(&default_home) {
            append_single_home_rules(rules, &default_home)?;
        }
    }
    Ok(())
}

fn append_single_home_rules(rules: &mut Vec<String>, home: &Path) -> Result<(), String> {
    let q_home = quote(home)?;
    let q_cur = quote(&home.join("current"))?;
    let q_prog = quote(&home.join("programs"))?;
    rules.push(format!("(deny file-read* file-write* (subpath {q_home}))"));
    rules.push(format!(
        "(deny network-outbound (remote unix-socket (subpath {q_home})))"
    ));
    rules.push(format!("(allow file-read-metadata (literal {q_home}))"));
    rules.push(format!("(allow file-read* (literal {q_cur}))"));
    rules.push(format!("(allow file-read* (subpath {q_prog}))"));
    Ok(())
}

fn push_path_views(out: &mut Vec<PathBuf>, path: PathBuf) {
    let resolved = canonical_path(&path);
    if !out.contains(&path) {
        out.push(path);
    }
    if !out.contains(&resolved) {
        out.push(resolved);
    }
}

const WRITE_DENY_REL: &[&str] = &[
    ".zshenv",
    ".zshrc",
    ".zprofile",
    ".zlogin",
    ".zlogout",
    ".bashrc",
    ".bash_profile",
    ".profile",
    ".gitconfig",
    ".git-credentials",
    ".ssh",
    ".gnupg",
    ".aws",
    ".netrc",
    ".bun/bin",
    ".cargo/bin",
    ".local/bin",
    ".config/lastdb",
    "Library/LaunchAgents",
    "Library/LaunchDaemons",
    "Library/Application Support",
    "Library/Preferences",
    "Library/Cron",
];

const READ_DENY_REL: &[&str] = &[
    ".config/lastdb",
    ".ssh",
    ".aws",
    ".gnupg",
    "Library/Keychains",
];

const UNLINK_PARENTS_REL: &[&str] = &[
    ".config",
    ".local",
    ".local/state",
    ".bun",
    ".cargo",
    "Library",
];

fn append_persistence_rules(rules: &mut Vec<String>) -> Result<(), String> {
    let mut write_denied = Vec::new();
    let mut read_denied = Vec::new();
    let mut unlink_parents = Vec::new();
    let reg_rel = format!(
        ".local/state/{}",
        disk_format::layout::APP_REGISTRY_CACHE_DIR
    );

    for user_home in user_home_dirs() {
        push_path_views(&mut unlink_parents, user_home.clone());
        for rel in UNLINK_PARENTS_REL {
            push_path_views(&mut unlink_parents, user_home.join(rel));
        }
        for rel in WRITE_DENY_REL {
            push_path_views(&mut write_denied, user_home.join(rel));
        }
        for (directory, _) in crate::agent_skill_setup::skill_directories(&user_home) {
            push_path_views(&mut write_denied, directory);
        }
        push_path_views(&mut write_denied, user_home.join(&reg_rel));
        for rel in READ_DENY_REL {
            push_path_views(&mut read_denied, user_home.join(rel));
        }
        push_path_views(&mut read_denied, user_home.join(&reg_rel));
    }
    append_xdg_and_system_paths(&mut unlink_parents, &mut write_denied, &mut read_denied);
    for parent in unlink_parents {
        rules.push(format!(
            "(deny file-write-unlink (literal {}))",
            quote(&parent)?
        ));
    }
    for path in write_denied {
        rules.push(format!("(deny file-write* (subpath {}))", quote(&path)?));
    }
    for path in read_denied {
        rules.push(format!("(deny file-read* (subpath {}))", quote(&path)?));
    }
    Ok(())
}

fn append_xdg_and_system_paths(
    unlink_parents: &mut Vec<PathBuf>,
    write_denied: &mut Vec<PathBuf>,
    read_denied: &mut Vec<PathBuf>,
) {
    if let Some(xdg_cfg) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        let base = canonical_path(Path::new(&xdg_cfg));
        push_path_views(unlink_parents, base.clone());
        push_path_views(write_denied, base.join("lastdb"));
        push_path_views(read_denied, base.join("lastdb"));
    }
    if let Some(xdg_state) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        let base = canonical_path(Path::new(&xdg_state));
        push_path_views(unlink_parents, base.clone());
        let reg = base.join(disk_format::layout::APP_REGISTRY_CACHE_DIR);
        push_path_views(write_denied, reg.clone());
        push_path_views(read_denied, reg);
    }
    for sys in [
        "/opt/homebrew/bin",
        "/opt/homebrew/sbin",
        "/usr/local/bin",
        "/usr/local/sbin",
        "/Library/LaunchAgents",
        "/Library/LaunchDaemons",
    ] {
        push_path_views(write_denied, PathBuf::from(sys));
    }
}

fn append_socket_rules(
    rules: &mut Vec<String>,
    spec: &SandboxSpec<'_>,
    home: &Path,
    socket: Option<&Path>,
    apps_root: &Path,
) -> Result<(), String> {
    const TMP_RE: &str = "(/[pP][rR][iI][vV][aA][tT][eE])?/[tT][mM][pP]";
    for prefix in [
        "[lL][aA][sS][tT][dD][bB]-[aA][pP][pP]-",
        "[lL][aA][sS][tT][dD][bB]-[lL][aA][uU][nN][cC][hH][eE][dD]-",
    ] {
        rules.push(format!(
            "(deny file-read* file-write* (regex #\"^{TMP_RE}/{prefix}\"))"
        ));
        rules.push(format!(
            "(deny network-outbound (remote unix-socket (regex #\"^{TMP_RE}/{prefix}\")))"
        ));
    }
    if let Some(socket) = socket {
        if let Some(socket_dir) = socket.parent().filter(|&dir| {
            dir != home
                && dir != apps_root
                && dir
                    .file_name()
                    .and_then(std::ffi::OsStr::to_str)
                    .is_some_and(|name| name.to_ascii_lowercase().starts_with("lastdb-app-"))
        }) {
            let q_dir = quote(socket_dir)?;
            rules.push(format!("(deny file-read* file-write* (subpath {q_dir}))"));
            rules.push(format!(
                "(deny network-outbound (remote unix-socket (subpath {q_dir})))"
            ));
            rules.push(format!("(allow file-read-metadata (literal {q_dir}))"));
        }
        allow_socket_literal(rules, socket)?;
    }
    for extra in spec.extra_sockets {
        let extra = canonical_path(extra);
        if !is_external_socket(home, &extra) {
            continue;
        }
        if let Some(extra_dir) = extra
            .parent()
            .filter(|&dir| dir != home && dir != apps_root)
        {
            rules.push(format!(
                "(allow file-read-metadata (literal {}))",
                quote(extra_dir)?
            ));
        }
        allow_socket_literal(rules, &extra)?;
    }
    if let Some(launcher_dir) = spec.launcher_socket_dir {
        let launcher_dir = canonical_path(launcher_dir);
        if is_external_socket(home, &launcher_dir) {
            let q_dir = quote(&launcher_dir)?;
            rules.push(format!("(allow file-read-metadata (literal {q_dir}))"));
            rules.push(format!("(allow file-read* (subpath {q_dir}))"));
            rules.push(format!(
                "(allow network-outbound (remote unix-socket (subpath {q_dir})))"
            ));
        }
    }
    Ok(())
}

fn allow_socket_literal(rules: &mut Vec<String>, socket: &Path) -> Result<(), String> {
    let q = quote(socket)?;
    rules.push(format!("(allow file-read* file-write* (literal {q}))"));
    rules.push(format!(
        "(allow network-outbound (remote unix-socket (path-literal {q})))"
    ));
    Ok(())
}

fn append_apps_rules(
    rules: &mut Vec<String>,
    spec: &SandboxSpec<'_>,
    home: &Path,
    apps_root: &Path,
    app_data: &Path,
) -> Result<(), String> {
    let q_root = quote(apps_root)?;
    rules.push(format!("(deny file-read* file-write* (subpath {q_root}))"));
    rules.push(format!("(deny file-write-unlink (literal {q_root}))"));
    rules.push(format!("(allow file-read* (literal {q_root}))"));
    if !spec.app_id.is_empty() {
        let self_root = canonical_path(&apps_root.join(spec.app_id));
        rules.push(format!(
            "(allow file-read* (subpath {}))",
            quote(&self_root)?
        ));
        rules.push(format!(
            "(deny file-read* (subpath {}))",
            quote(&self_root.join("data"))?
        ));
        rules.push(format!(
            "(deny file-read* (literal {}))",
            quote(&self_root.join("last-steps.log"))?
        ));
    }
    for dep in spec.dependency_apps {
        let dep_root = canonical_path(&apps_root.join(dep));
        rules.push(format!(
            "(allow file-read-metadata (literal {}))",
            quote(&dep_root)?
        ));
        rules.push(format!(
            "(allow file-read* (literal {}))",
            quote(&dep_root.join("current"))?
        ));
        rules.push(format!(
            "(allow file-read* (subpath {}))",
            quote(&dep_root.join("versions"))?
        ));
    }
    // A dependency's command runs inside this app's sandbox. With the
    // `dependency_data` launcher extension it may use its own data folder.
    let allowed = spec.allow_dependency_data;
    for data in spec.dependency_data.iter().filter(|_| allowed) {
        let data = canonical_path(data);
        rules.push(format!(
            "(allow file-read* file-write* (subpath {}))",
            quote(&data)?
        ));
    }
    append_apps_writable_and_sibling_rules(rules, spec, home, apps_root, app_data)
}

fn append_apps_writable_and_sibling_rules(
    rules: &mut Vec<String>,
    spec: &SandboxSpec<'_>,
    home: &Path,
    apps_root: &Path,
    app_data: &Path,
) -> Result<(), String> {
    let escaped_root = regex_escape_path(apps_root)?;
    if spec.allow_agent_skill_discovery {
        super::skill_rules::append(rules, &escaped_root)?;
    }
    if spec.allow_app_bind_children || spec.allow_sibling_manifests {
        rules.push(format!(
            "(allow file-read-metadata (regex #\"^{escaped_root}/[^/]+$\"))"
        ));
        rules.push(format!(
            "(allow file-read* (regex #\"^{escaped_root}/[^/]+/(current|versions(/|$))\"))"
        ));
    }
    if spec.allow_app_bind_children {
        rules.push(format!(
            "(allow file-read* file-write* (regex #\"^{escaped_root}/[^/]+/data(/|$)\"))"
        ));
    }
    let mut anc = app_data.parent();
    while let Some(dir) = anc.filter(|d| d.starts_with(apps_root) && *d != apps_root) {
        rules.push(format!(
            "(allow file-read-metadata (literal {}))",
            quote(dir)?
        ));
        anc = dir.parent();
    }
    rules.push(format!(
        "(allow file-read* file-write* (subpath {}))",
        quote(app_data)?
    ));
    if let Some(source) = spec.install_source.map(canonical_path) {
        if is_external_socket(home, &source) {
            rules.push(format!(
                "(allow file-read* file-write* (subpath {}))",
                quote(&source)?
            ));
        }
    }
    if let Some(log) = spec.step_log {
        append_step_log_rules(rules, log, home, apps_root)?;
    }
    for private_file in [
        disk_format::layout::PRIVATE_LISTS_FILE,
        disk_format::layout::PRIVATE_LISTS_LOCK_FILE,
        disk_format::layout::DEPENDENCY_TRANSACTION_FILE,
    ] {
        rules.push(format!(
            "(deny file-read* file-write* (literal {}))",
            quote(&apps_root.join(private_file))?
        ));
    }
    Ok(())
}

fn append_step_log_rules(
    rules: &mut Vec<String>,
    raw_log: &Path,
    home: &Path,
    apps_root: &Path,
) -> Result<(), String> {
    let check_regular = |candidate: &Path| match std::fs::symlink_metadata(candidate) {
        Ok(meta) if !meta.file_type().is_symlink() && meta.is_file() => Ok(()),
        Ok(_) => Err("step log must be a regular file, not a symlink".to_owned()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!(
            "cannot inspect step log {}: {e}",
            candidate.display()
        )),
    };
    check_regular(raw_log)?;
    let parent = raw_log.parent().ok_or("step log requires a parent")?;
    let name = raw_log.file_name().ok_or("step log requires a file name")?;
    let canon_parent = canonical_path(parent);
    let log = canon_parent.join(name);
    check_regular(&log)?;
    if canon_parent.starts_with(apps_root)
        && log.starts_with(apps_root)
        && is_external_socket(home, &log)
    {
        let q_log = quote(&log)?;
        rules.push(format!("(allow file-read-metadata (literal {q_log}))"));
        rules.push(format!("(allow file-write-data (literal {q_log}))"));
    }
    Ok(())
}
