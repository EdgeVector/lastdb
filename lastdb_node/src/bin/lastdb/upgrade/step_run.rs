//! Run one `lastdb upgrade step` in the program of the build it checks (see `step`).
//! The step's notes reach the person on stderr; its one reply line comes back on stdout.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use disk_format::dto_upgrade::{UpgradeProbe, UpgradeStepReply};
use disk_format::versions::UPGRADE_HANDOFF_VERSION;

/// The `lastdb` program next to the daemon program the service job runs now.
pub(super) fn program_of_job(label: &str) -> Result<PathBuf, String> {
    let daemon = super::service::program_of(label)?;
    let daemon = std::fs::canonicalize(&daemon)
        .map_err(|e| format!("cannot resolve {}: {e}", daemon.display()))?;
    let dir = daemon
        .parent()
        .ok_or_else(|| format!("{} has no folder", daemon.display()))?;
    Ok(dir.join("lastdb"))
}

fn last_line(program: &Path, home: &Path, args: &[String]) -> Result<String, String> {
    let out = Command::new(program)
        .arg("--data-dir")
        .arg(home)
        .args(["upgrade", "step"])
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .map_err(|e| format!("cannot run {}: {e}", program.display()))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let line = stdout.lines().rev().find(|l| !l.trim().is_empty());
    match (out.status.success(), line) {
        (true, Some(line)) => Ok(line.to_owned()),
        _ => Err(format!(
            "{} upgrade step {} exited {} without a reply",
            program.display(),
            args.first().map_or("", String::as_str),
            out.status
        )),
    }
}

/// The handoff version and build of a program. A program without `lastdb upgrade step`
/// predates the per-build upgrade: the error says how to move from it.
pub(super) fn probe(program: &Path, home: &Path) -> Result<UpgradeProbe, String> {
    let line = last_line(program, home, &["probe".to_owned()]).map_err(|_| {
        format!(
            "{} has no 'lastdb upgrade step': it predates the upgrade in which each build checks its own daemon. Move from it once with that build's own upgrade: '{} --data-dir {} upgrade'",
            program.display(),
            program.display(),
            home.display()
        )
    })?;
    let probe: UpgradeProbe = serde_json::from_str(&line).map_err(|_| {
        format!(
            "{} speaks another upgrade handoff than this build (version {UPGRADE_HANDOFF_VERSION}); move with that build's own 'lastdb upgrade'",
            program.display()
        )
    })?;
    if probe.handoff_version != UPGRADE_HANDOFF_VERSION {
        return Err(format!(
            "{} speaks upgrade handoff version {}, this build version {UPGRADE_HANDOFF_VERSION}; move with the older build's own 'lastdb upgrade'",
            program.display(),
            probe.handoff_version
        ));
    }
    Ok(probe)
}

/// Run a step and read its reply.
pub(super) fn run(
    program: &Path,
    home: &Path,
    args: &[String],
) -> Result<UpgradeStepReply, String> {
    let line = last_line(program, home, args)?;
    let reply: UpgradeStepReply = serde_json::from_str(&line)
        .map_err(|e| format!("{} replied with no step reply: {e}", program.display()))?;
    if reply.handoff_version != UPGRADE_HANDOFF_VERSION {
        return Err(format!(
            "{} replied with handoff version {}",
            program.display(),
            reply.handoff_version
        ));
    }
    Ok(reply)
}
