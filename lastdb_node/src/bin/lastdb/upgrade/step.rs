//! `lastdb upgrade step`: what one program does against its own daemon during an upgrade.
//!
//! Each build talks to its own daemon only, through its own contract. The program that
//! runs `lastdb upgrade` asks the old build's program to check and drain the old daemon
//! (`before`), and the new build's program to check the new daemon against what the old
//! one reported (`after`). Each step prints one `UpgradeStepReply` line on stdout; the
//! notes go to stderr. Formats: `disk_format::dto_upgrade`.

use std::path::Path;
use std::time::{Duration, Instant};

use disk_format::dto_upgrade::{
    UpgradeAckTarget, UpgradeHandoff, UpgradeProbe, UpgradeSample, UpgradeStepReply,
};
use disk_format::versions::UPGRADE_HANDOFF_VERSION;

use super::args::{AfterArgs, StepCommand};
use super::checks::build_matches;
use super::daemon::{self, Drain, Sample, Snapshot};
use super::procs;
use super::service;
use super::state::Paths;
use super::switch::{note, poll};

pub(super) fn run(home: &Path, step: &StepCommand) -> Result<(), String> {
    let line = match step {
        StepCommand::Probe => serde_json::to_string(&UpgradeProbe {
            handoff_version: UPGRADE_HANDOFF_VERSION,
            build: own_build(),
        }),
        StepCommand::Before {
            label,
            accept_backup_behind,
        } => serde_json::to_string(&before(home, label, *accept_backup_behind)),
        StepCommand::After(args) => serde_json::to_string(&after(home, args)),
        StepCommand::CancelStop => {
            daemon::cancel_stop(&Paths::new(home).socket());
            serde_json::to_string(&answer("ok", true, "the hold is cancelled"))
        }
    }
    .map_err(|e| e.to_string())?;
    println!("{line}");
    Ok(())
}

/// The version word of this program's build.
pub(super) fn own_build() -> String {
    let build = lastdb_node::version::build_version();
    build
        .split(|c: char| c.is_whitespace() || c == '+' || c == '(')
        .next()
        .unwrap_or(build)
        .to_owned()
}

fn answer(step: &str, ok: bool, message: impl Into<String>) -> UpgradeStepReply {
    UpgradeStepReply {
        handoff_version: UPGRADE_HANDOFF_VERSION,
        step: step.to_owned(),
        ok,
        message: message.into(),
        pid: None,
        handoff: None,
        may_hold: false,
    }
}

/// Preflight, the apps record and the drain of this build's own daemon. A refusal in the
/// drain cancels the hold, so the daemon takes writes again.
fn before(home: &Path, label: &str, accept_behind: bool) -> UpgradeStepReply {
    let socket = Paths::new(home).socket();
    let pid = match service::service_pid(label) {
        Ok(pid) => pid,
        Err(e) => return answer("preflight", false, e),
    };
    let snap = match daemon::preflight(&socket, pid) {
        Ok(snap) => snap,
        Err(e) => return answer("preflight", false, format!("preflight failed: {e}")),
    };
    note(&format!(
        "preflight passed: pid {}, build {}, spool head {} acked {}",
        snap.pid, snap.build, snap.head, snap.acked
    ));
    // What the installed apps can do on this build, read before the drain.
    let apps = super::apps::before(home);
    let drained = match daemon::prepare_stop(&socket) {
        Drain::Done(d) => d,
        Drain::Failed { message, may_hold } => {
            if may_hold {
                daemon::cancel_stop(&socket);
            }
            return answer("drain", false, message);
        }
    };
    if drained.cloud == "behind" && !accept_behind {
        daemon::cancel_stop(&socket);
        let missing = drained.missing_entries();
        return answer(
            "drain",
            false,
            format!(
                "{missing} entries are not in the cloud backup yet ({}); nothing changed. Run again later, or pass --accept-backup-behind to accept a smaller cloud recovery point",
                drained.detail
            ),
        );
    }
    let sample = match reread_sample(&socket, &snap) {
        Ok(sample) => sample,
        Err(e) => {
            daemon::cancel_stop(&socket);
            return answer(
                "drain",
                false,
                format!("cannot read the sample record: {e}"),
            );
        }
    };
    let cloud_on = drained.cloud != "off" && snap.cloud_connected;
    let database_ack_targets = if drained.cloud == "current" {
        drained
            .databases
            .iter()
            .filter(|db| db.head > 0)
            .map(|db| UpgradeAckTarget {
                database: db.id.clone(),
                acked: db.head,
            })
            .collect()
    } else {
        Vec::new()
    };
    let handoff = UpgradeHandoff {
        handoff_version: UPGRADE_HANDOFF_VERSION,
        build: snap.build,
        pid: snap.pid,
        start_ts: snap.start_ts,
        user_hash: snap.user_hash,
        sample: sample.map(|s| UpgradeSample {
            schema: s.schema,
            hash: s.hash,
            range: s.range,
            record_digest: s.record_hash,
        }),
        ack_target: (cloud_on && drained.cloud != "behind").then_some(drained.head),
        database_ack_targets,
        apps,
    };
    UpgradeStepReply {
        pid: Some(handoff.pid),
        handoff: Some(handoff),
        ..answer("ok", true, format!("drained: cloud {}", drained.cloud))
    }
}

/// The sample record is read again after the drain, when writes are refused, so the digest
/// the new daemon must match is the digest of the data that was stopped.
fn reread_sample(socket: &Path, snap: &Snapshot) -> Result<Option<Sample>, String> {
    let Some(s) = &snap.sample else {
        return Ok(None);
    };
    let record_hash = daemon::record_hash(socket, &s.schema, &s.hash, s.range.as_deref())?;
    Ok(Some(Sample {
        record_hash,
        ..s.clone()
    }))
}

/// The checks of this build's own daemon after a start: verify, then the apps, then the soak.
fn after(home: &Path, args: &AfterArgs) -> UpgradeStepReply {
    let handoff = match read_handoff(&args.handoff) {
        Ok(handoff) => handoff,
        Err(e) => return answer("verify", false, format!("verify failed: {e}")),
    };
    let socket = Paths::new(home).socket();
    let verified = poll(
        Duration::from_secs(args.verify_secs),
        Duration::from_secs(2),
        || verify_once(&socket, args, &handoff),
    );
    let pid = match verified {
        Ok(pid) => pid,
        Err(e) => return answer("verify", false, format!("verify failed: {e}")),
    };
    note(&format!("verified: pid {pid} runs {}", args.expect));
    let with_pid = |reply: UpgradeStepReply| UpgradeStepReply {
        pid: Some(pid),
        ..reply
    };
    if args.apps {
        if let Err(e) = super::apps::still_work(home, &handoff.apps) {
            return with_pid(answer("apps", false, format!("apps: {e}")));
        }
    }
    if args.soak_secs > 0 {
        if let Err(e) = soak(&socket, args, &handoff, pid) {
            return with_pid(answer("soak", false, format!("soak: {e}")));
        }
    }
    // The driver can still be the old CLI. Only the verified destination
    // has the new skills. Recovery checks use --readable and skip this.
    if args.must_differ && args.apps && !args.readable {
        crate::agent_skill_setup::refresh_after_upgrade(home);
    }
    with_pid(answer(
        "ok",
        true,
        format!("pid {pid} runs {}", args.expect),
    ))
}

fn read_handoff(path: &Path) -> Result<UpgradeHandoff, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let handoff: UpgradeHandoff = serde_json::from_str(&text)
        .map_err(|e| format!("{} is not an upgrade handoff: {e}", path.display()))?;
    if handoff.handoff_version != UPGRADE_HANDOFF_VERSION {
        return Err(format!(
            "the handoff is version {}, this build reads version {UPGRADE_HANDOFF_VERSION}",
            handoff.handoff_version
        ));
    }
    Ok(handoff)
}

/// One pass of the post-start checks. `--readable` asks only that the sample key reads (the
/// old build after a rollback, since the new build may have changed the record); otherwise
/// the sample record must read exactly as it did after the drain.
fn verify_once(socket: &Path, args: &AfterArgs, handoff: &UpgradeHandoff) -> Result<u32, String> {
    if !daemon::health_ok(socket) {
        return Err("the daemon does not answer /health".into());
    }
    let (pid, _, build) = daemon::boot_identity(socket)?;
    if service::service_pid(&args.label)? != Some(pid) {
        return Err("the daemon on the socket is not the service's process".into());
    }
    if args.must_differ && pid == handoff.pid {
        return Err("the old process still answers".into());
    }
    if !build_matches(&build, &args.expect) {
        return Err(format!(
            "the daemon reports build {build}, not {}",
            args.expect
        ));
    }
    if daemon::writer_failed(socket)? {
        return Err("the writer has failed".into());
    }
    if daemon::user_hash(socket)? != handoff.user_hash {
        return Err("the owner user hash changed".into());
    }
    if let Some(sample) = &handoff.sample {
        let now = daemon::record_hash(
            socket,
            &sample.schema,
            &sample.hash,
            sample.range.as_deref(),
        )?;
        if !args.readable && now != sample.record_digest {
            return Err("the sample record reads differently than before the stop".into());
        }
    }
    Ok(pid)
}

/// Every five seconds: same pid, healthy, writer not failed, memory under the limit. With
/// cloud sync on, `acked` must reach the pre-stop head across synced databases.
fn soak(socket: &Path, args: &AfterArgs, handoff: &UpgradeHandoff, pid: u32) -> Result<(), String> {
    let end = Instant::now() + Duration::from_secs(args.soak_secs);
    let need_ack = handoff.ack_target.is_some() || !handoff.database_ack_targets.is_empty();
    let mut acked_ok = !need_ack;
    loop {
        let (now_pid, _, _) = daemon::boot_identity(socket)?;
        if now_pid != pid {
            return Err(format!("the daemon restarted (pid {pid} became {now_pid})"));
        }
        if !daemon::health_ok(socket) {
            return Err("health failed".into());
        }
        if daemon::writer_failed(socket)? {
            return Err("the writer failed".into());
        }
        if let Some(mb) = procs::rss_mb(pid) {
            if args.rss_limit_mb > 0 && mb > args.rss_limit_mb {
                return Err(format!(
                    "memory {mb} MB is above the {} MB limit",
                    args.rss_limit_mb
                ));
            }
        }
        if need_ack && daemon::acked_reached(socket, handoff)? {
            acked_ok = true;
        }
        if Instant::now() >= end {
            break;
        }
        std::thread::sleep(Duration::from_secs(5));
    }
    if acked_ok {
        Ok(())
    } else {
        Err("the cloud backup did not reach the position it had before the stop".into())
    }
}
