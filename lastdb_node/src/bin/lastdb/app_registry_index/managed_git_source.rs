//! A git source: clone the proved commit of a registry row, and check that an installed
//! checkout still sits at that commit with no tracked change.

use std::path::Path;

use super::{str_err, ListEntry};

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
