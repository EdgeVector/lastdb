//! `lastdb upgrade --status` and the `Upgrade:` line of `lastdb status`. Both read only
//! local files: the installed pairs, the config, the history and the last verified list.

use std::path::Path;

use disk_format::dto_ops::UpgradeHistoryEntry;
use lastdb_node::profile::endpoints::Environment;
use serde::Serialize;

use super::config::Config;
use super::fetch::cached_list;
use super::list::{parse_time, NodeList};
use super::select::{in_share, is_newer, withdrawn_running, Running};
use super::service::StopWindow;
use super::stage::read_release;
use super::state::{self, Paths};

fn running_of(paths: &Paths) -> Option<Running> {
    let version = paths.link_version(&paths.current())?;
    let release = read_release(&paths.program(&version));
    Some(Running { version, release })
}

fn local_time(stamp: &str) -> String {
    parse_time(stamp).map_or_else(
        || stamp.to_owned(),
        |t| t.with_timezone(&chrono::Local).format("%H:%M").to_string(),
    )
}

/// The newest active release that is newer than the running pair and not rejected.
fn newest_candidate<'a>(
    list: &'a NodeList,
    running: &Running,
    rejected: &[String],
) -> Option<&'a super::list::Release> {
    list.releases
        .iter()
        .find(|r| r.active() && is_newer(r, running) && !rejected.contains(&r.version))
}

/// The one `Upgrade:` line.
pub(crate) fn status_line(home: &Path) -> String {
    let paths = Paths::new(home);
    let Some(running) = running_of(&paths) else {
        return "Upgrade: not set up (run 'lastdb service install', or 'lastdb service adopt --label <label>' for an existing job)".into();
    };
    let (cfg, _) = Config::load(&paths).unwrap_or_else(|_| (Config::defaults(), false));
    if let Some(last) = state::last_history(&paths) {
        let result = last.result.as_str();
        if matches!(result, "rolled-back" | "needs-human") {
            let at = if last.finished_at.is_empty() {
                String::new()
            } else {
                format!(" at {}", local_time(&last.finished_at))
            };
            let from = if last.to.is_empty() {
                "?"
            } else {
                last.to.as_str()
            };
            let why = last.step.as_str();
            let word = if result == "rolled-back" {
                "rolled back from"
            } else {
                "needs a human after trying"
            };
            return format!(
                "Upgrade: {word} {from}{at} ({why}: {})",
                first_sentence(&last.detail)
            );
        }
    }
    let Some(release) = &running.release else {
        return format!(
            "Upgrade: {} has no release record (installed with --pair or before updates); automatic upgrades skip it",
            running.version
        );
    };
    let env = Environment::for_upgrade().unwrap_or(Environment::Prod);
    let list = cached_list(&paths, env, &cfg.channel);
    let rejected = state::rejected(&paths);
    if let Some(list) = &list {
        if let Some(w) = withdrawn_running(list, &running) {
            let reason = w.withdrawn_reason.as_deref().unwrap_or("no reason given");
            let failed = paths
                .link_version(&paths.previous())
                .filter(|p| rejected.contains(p));
            let next = match failed {
                Some(p) => format!(
                    "the rollback to {p} failed and automatic runs do not try it again; run 'lastdb upgrade --rollback' or 'lastdb upgrade --clear-rejected {p}'"
                ),
                None if cfg.auto == "apply" => "it rolls back at the next hourly check".into(),
                None => "run 'lastdb upgrade --rollback'".into(),
            };
            return format!(
                "Upgrade: {} is withdrawn ({reason}); {next}",
                running.version
            );
        }
        if let Some(candidate) = newest_candidate(list, &running, &rejected) {
            let percent = candidate.rollout.percent;
            let id = state::read_install_id(&paths).unwrap_or_default();
            if !id.is_empty() && in_share(&id, candidate) {
                return match cfg.auto.as_str() {
                    "apply" => format!(
                        "Upgrade: {} installs in the window {} ({}, rollout {percent}%)",
                        candidate.version, cfg.window, cfg.channel
                    ),
                    _ => format!(
                        "Upgrade: {} is available ({}, rollout {percent}%); run 'lastdb upgrade'",
                        candidate.version, cfg.channel
                    ),
                };
            }
            return format!(
                "Upgrade: {} is rolling out ({percent}%) and has not reached this install yet ({})",
                candidate.version, cfg.channel
            );
        }
    }
    let note = if cfg.auto == "off" {
        "; automatic upgrades are off"
    } else {
        ""
    };
    let published = local_date(&release.published_at);
    format!(
        "Upgrade: {} is current ({}, published {published}){note}",
        running.version, cfg.channel
    )
}

fn local_date(stamp: &str) -> String {
    parse_time(stamp).map_or_else(
        || stamp.to_owned(),
        |t| {
            t.with_timezone(&chrono::Local)
                .format("%Y-%m-%d")
                .to_string()
        },
    )
}

fn first_sentence(text: &str) -> String {
    let line = text.lines().next().unwrap_or("");
    let cut = line.find(". ").map_or(line.len(), |i| i + 1);
    line[..cut].trim().to_owned()
}

/// True while another process holds the upgrade lock: an upgrade, soak or rollback is
/// running now. The history gets its line only when the attempt ends. This never creates
/// the lock file.
fn upgrade_running(paths: &Paths) -> bool {
    let path = paths.dir().join(disk_format::layout::UPGRADE_LOCK_FILE);
    let Ok(file) = std::fs::File::open(path) else {
        return false;
    };
    matches!(
        file.try_lock_shared(),
        Err(std::fs::TryLockError::WouldBlock)
    )
}

/// A newer release in the last verified list, in the `--status` report.
#[derive(Serialize)]
pub(super) struct AvailableRelease {
    version: String,
    published_at: String,
    rollout_percent: u64,
    in_share: bool,
}

/// The `lastdb upgrade --status` report; `--json` prints it as is.
#[derive(Serialize)]
pub(super) struct UpgradeStatusReport {
    home: String,
    current: Option<String>,
    release_record: Option<bool>,
    previous: Option<String>,
    configured: bool,
    channel: String,
    auto: String,
    window: String,
    service_label: Option<String>,
    stop_window: Option<StopWindow>,
    list_seq: Option<u64>,
    list_generated_at: Option<String>,
    available: Option<AvailableRelease>,
    upgrade_running: bool,
    last_attempt: Option<UpgradeHistoryEntry>,
    rejected: Vec<String>,
    summary: String,
}

/// The full `--status` report.
pub(super) fn report(paths: &Paths, cfg: &Config, configured: bool) -> UpgradeStatusReport {
    let running = running_of(paths);
    let previous = paths.link_version(&paths.previous());
    let env = Environment::for_upgrade().unwrap_or(Environment::Prod);
    let rejected = state::rejected(paths);
    let list = cached_list(paths, env, &cfg.channel);
    let available = match (&list, &running) {
        (Some(list), Some(r)) => newest_candidate(list, r, &rejected).map(|c| AvailableRelease {
            version: c.version.clone(),
            published_at: c.published_at.clone(),
            rollout_percent: c.rollout.percent,
            in_share: state::read_install_id(paths).is_some_and(|id| in_share(&id, c)),
        }),
        _ => None,
    };
    UpgradeStatusReport {
        home: paths.home.display().to_string(),
        current: running.as_ref().map(|r| r.version.clone()),
        release_record: running.as_ref().map(|r| r.release.is_some()),
        previous,
        configured,
        channel: cfg.channel.clone(),
        auto: cfg.auto.clone(),
        window: cfg.window.clone(),
        service_label: cfg.service_label.clone(),
        stop_window: cfg
            .service_label
            .as_deref()
            .map(|label| super::service::stop_window_report(label, cfg.stop_timeout_secs)),
        list_seq: list.as_ref().map(|l| l.seq),
        list_generated_at: list.as_ref().map(|l| l.generated_at.clone()),
        available,
        upgrade_running: upgrade_running(paths),
        last_attempt: state::last_history(paths),
        rejected,
        summary: status_line(&paths.home),
    }
}

pub(super) fn print_report(v: &UpgradeStatusReport) {
    let text = |value: Option<&String>| value.map_or_else(|| "-".to_owned(), Clone::clone);
    println!(
        "Current:  {} (release record: {})",
        text(v.current.as_ref()),
        if v.release_record == Some(true) {
            "yes"
        } else {
            "no"
        }
    );
    println!("Previous: {}", text(v.previous.as_ref()));
    println!(
        "Channel:  {}   Auto: {}   Window: {}",
        v.channel, v.auto, v.window
    );
    println!("Service:  {}", text(v.service_label.as_ref()));
    if let Some(w) = &v.stop_window {
        println!(
            "Stop window: {} s granted ({}), a clean stop needs up to {} s",
            w.granted_secs
                .map_or_else(|| "no limit".to_owned(), |n| n.to_string()),
            w.source,
            w.needed_secs
        );
    }
    match &v.available {
        Some(a) => println!(
            "Available: {} (rollout {}%, this install {})",
            a.version,
            a.rollout_percent,
            if a.in_share {
                "is in the share"
            } else {
                "is not in the share yet"
            }
        ),
        None => println!("Available: nothing newer in the last verified list"),
    }
    if v.upgrade_running {
        println!("Upgrade in progress now (installing, soaking or rolling back); the last attempt below is an earlier one.");
    }
    match &v.last_attempt {
        Some(l) => println!(
            "Last attempt: {} -> {} ({}) {} at step {}: {}",
            l.from, l.to, l.trigger, l.result, l.step, l.detail
        ),
        None => println!("Last attempt: none"),
    }
    println!(
        "Rejected: {}",
        if v.rejected.is_empty() {
            "none".to_owned()
        } else {
            v.rejected.join(", ")
        }
    );
    println!("{}", v.summary);
}
