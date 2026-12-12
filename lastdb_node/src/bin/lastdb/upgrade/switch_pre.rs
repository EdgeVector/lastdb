//! Steps 3 and 4 of the switch: preflight and drain, run by the old build's own program
//! against its own daemon (`lastdb upgrade step before`), and the steps that ask each
//! build's program about its daemon.

use std::path::{Path, PathBuf};

use disk_format::dto_upgrade::UpgradeStepReply;

use super::service;
use super::step_run;
use super::switch::{note, Outcome, Progress, Switch};

impl Switch<'_> {
    /// The program of the build that runs `to`.
    pub(super) fn new_program(&self) -> PathBuf {
        self.paths.program(&self.to).join("lastdb")
    }

    /// Run a step in a program.
    pub(super) fn step(&self, program: &Path, args: &[&str]) -> Result<UpgradeStepReply, String> {
        let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
        step_run::run(program, &self.paths.home, &args)
    }

    /// Let the old daemon take writes again. Best effort, like the drain's own cancel.
    pub(super) fn cancel_old_hold(&self, progress_program: &Path) {
        if let Err(e) = self.step(progress_program, &["cancel-stop"]) {
            note(&format!("cannot cancel the hold on the old daemon: {e}"));
        }
    }

    /// The post-start checks of `expect` by its own program. The old build after a rollback
    /// checks only that the sample key reads, with no apps check and no soak.
    pub(super) fn check_after(
        &self,
        program: &Path,
        progress: &Progress,
        expect: &str,
        new_build: bool,
    ) -> Result<UpgradeStepReply, String> {
        let file = progress.handoff_file.to_string_lossy().into_owned();
        let soak = self.cfg.soak_secs.to_string();
        let rss = self.cfg.rss_limit_mb.to_string();
        let mut args: Vec<&str> = vec![
            "after",
            "--label",
            self.label,
            "--handoff",
            file.as_str(),
            "--expect",
            expect,
        ];
        if new_build {
            args.extend([
                "--must-differ",
                "--apps",
                "--soak-secs",
                soak.as_str(),
                "--rss-limit-mb",
                rss.as_str(),
            ]);
        } else {
            args.push("--readable");
        }
        self.step(program, &args)
    }

    /// Steps 3 and 4: preflight, then the drain, both by the old build's program. A failure
    /// here changes nothing: a refusal after the drain cancels the hold so the daemon takes
    /// writes again.
    pub(super) fn preflight_and_drain(&self) -> Result<Progress, (&'static str, Outcome)> {
        let refuse = |e: String| ("preflight", Outcome::refused(e));
        service::stop_time_ok(self.label, self.cfg.stop_timeout_secs).map_err(refuse)?;
        let old_program = step_run::program_of_job(self.label).map_err(refuse)?;
        // Both programs must speak this build's handoff before anything changes.
        step_run::probe(&old_program, &self.paths.home).map_err(refuse)?;
        step_run::probe(&self.new_program(), &self.paths.home).map_err(refuse)?;

        let mut args: Vec<&str> = vec!["before", "--label", self.label];
        if self.accept_behind {
            args.push("--accept-backup-behind");
        }
        let reply = self.step(&old_program, &args).map_err(refuse)?;
        if !reply.ok {
            let step = if reply.step == "drain" {
                "drain"
            } else {
                "preflight"
            };
            return Err((step, Outcome::refused(reply.message)));
        }
        let Some(handoff) = reply.handoff else {
            self.cancel_old_hold(&old_program);
            return Err(refuse(
                "the old build's drain replied without a handoff".into(),
            ));
        };
        let handoff_file = self
            .paths
            .dir()
            .join(disk_format::layout::UPGRADE_HANDOFF_FILE);
        let written = serde_json::to_vec_pretty(&handoff)
            .map_err(|e| e.to_string())
            .and_then(|bytes| {
                std::fs::write(&handoff_file, bytes)
                    .map_err(|e| format!("cannot write {}: {e}", handoff_file.display()))
            });
        if let Err(e) = written {
            self.cancel_old_hold(&old_program);
            return Err(("drain", Outcome::refused(e)));
        }
        note(&format!(
            "drained: pid {} of build {}; handoff in {}",
            handoff.pid,
            handoff.build,
            handoff_file.display()
        ));
        Ok(Progress {
            handoff,
            handoff_file,
            old_program,
            old_current: std::fs::read_link(self.paths.current()).ok(),
            old_previous: std::fs::read_link(self.paths.previous()).ok(),
            switched: false,
            rewrote: false,
            started_new: false,
        })
    }
}
