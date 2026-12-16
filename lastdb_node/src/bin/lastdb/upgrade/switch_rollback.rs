//! The automatic rollback of the switch, and the restart of the old job after a stop that
//! did not finish. Nothing here kills a process, deletes a home or removes a program.

use std::path::PathBuf;
use std::time::Duration;

use super::procs;
use super::service;
use super::state::{self, atomic_symlink};
use super::switch::{note, poll, Outcome, Progress, Switch};

impl Switch<'_> {
    /// Go back to the old pair: stop whatever runs, put the links and the job file back,
    /// start, and verify the old build. When the new build ran, it goes to `rejected`
    /// first, whatever the rollback's outcome, so no automatic run tries it again.
    pub(super) fn roll_back(
        &self,
        progress: &Progress,
        reason: &str,
        step: &'static str,
    ) -> (&'static str, Outcome) {
        note(&format!("rolling back: {reason}"));
        let rejected = progress.started_new && self.to != self.from;
        if rejected {
            if let Err(e) = state::add_rejected(self.paths, &self.to) {
                note(&format!("cannot record the rejected version: {e}"));
            }
        }
        let fail = |what: String| {
            let tail = if rejected {
                format!(" {} is rejected.", self.to)
            } else {
                String::new()
            };
            (
                step,
                Outcome::needs_human(format!(
                    "{reason}. {what}. Nothing was killed or deleted; both program folders are on disk.{tail}"
                )),
            )
        };
        if let Err(e) = self.stop_new(progress) {
            return fail(e);
        }
        if progress.switched {
            let restore = |link: PathBuf, old: &Option<PathBuf>| match old {
                Some(target) => atomic_symlink(&link, target),
                None => match std::fs::remove_file(&link) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.to_string()),
                    _ => Ok(()),
                },
            };
            let result = restore(self.paths.current(), &progress.old_current)
                .and_then(|()| restore(self.paths.previous(), &progress.old_previous));
            if let Err(e) = result {
                return fail(format!("Rollback could not restore the links: {e}"));
            }
        }
        // A raised marker makes the old build unopenable. Refuse before start_old so
        // rollback never leaves the home without a serving process. `old_program` is the
        // lastdb binary; check_home_format wants that binary's folder (sibling lastdbd).
        let Some(old_dir) = progress.old_program.parent() else {
            return fail(format!(
                "Rollback cannot start the old build: {} has no program folder",
                progress.old_program.display()
            ));
        };
        if let Err(e) = super::checks::check_home_format(old_dir, &self.paths.home) {
            return fail(format!(
                "Rollback cannot start the old build: the home marker is beyond what {} opens ({})",
                self.from,
                e.message()
            ));
        }
        if let Err(e) = self.start_old() {
            return fail(format!("Rollback could not start the old build: {e}"));
        }
        // The new build may have taken writes, so the sample key must read, not match.
        if let Err(e) = self.verify_old(progress) {
            return fail(format!("The old build did not verify after rollback: {e}"));
        }
        let message = if rejected {
            format!(
                "rolled back to {}: {reason}. {} is rejected and automatic runs skip it.",
                self.from, self.to
            )
        } else {
            format!("the old build {} runs again: {reason}.", self.from)
        };
        (step, Outcome::rolled_back(message))
    }

    /// Step 5 did not finish: the old process outlived the stop bound, or something still
    /// answers on the socket. The links and the job file are untouched, so the job still
    /// names the old build. Start it again and fail; never kill. Needs a human only when
    /// the old job cannot be started again.
    pub(super) fn restart_old(&self, progress: &Progress, reason: &str) -> (&'static str, Outcome) {
        let (pid, label, from) = (progress.handoff.pid, self.label, &self.from);
        let by_hand = || service::start_command(label);
        if procs::alive(pid) {
            let own = service::is_loaded(label).unwrap_or(false)
                && service::service_pid(label).ok().flatten() == Some(pid);
            if own {
                // The bound covers the job's own stop window, so a stop under way would
                // have ended by now: this stop never took effect.
                self.cancel_old_hold(&progress.old_program);
                return (
                    "stop",
                    Outcome::refused(format!(
                        "{reason}. The stop did not take effect: the daemon still runs under {label} and takes writes again; nothing changed"
                    )),
                );
            }
            return match service::start_queued(label) {
                Ok(()) => (
                    "stop",
                    Outcome::rolled_back(format!(
                        "{reason}. A start of the old build {from} is queued and runs once pid {pid} exits; nothing switched"
                    )),
                ),
                Err(e) => (
                    "stop",
                    Outcome::needs_human(format!(
                        "{reason}. The job is stopping and nothing will start it again ({e}). When pid {pid} has exited, run '{}' to start {from} again; nothing switched",
                        by_hand()
                    )),
                ),
            };
        }
        note(&format!("{reason}; starting the old build {from} again"));
        if let Err(e) = self.start_old() {
            return (
                "stop",
                Outcome::needs_human(format!(
                    "{reason}. The old build {from} could not be started again: {e}. Run '{}'; nothing switched",
                    by_hand()
                )),
            );
        }
        match self.verify_old(progress) {
            Ok(_) => (
                "stop",
                Outcome::rolled_back(format!(
                    "{reason}. The old daemon exited late; the old build {from} runs again and nothing switched"
                )),
            ),
            Err(e) => (
                "stop",
                Outcome::needs_human(format!(
                    "{reason}. The old build {from} was started again but did not verify: {e}; nothing switched"
                )),
            ),
        }
    }

    /// Stop whatever the job runs now, and wait within the stop bound for the service to
    /// unload, its process to exit, and its socket to stop answering.
    fn stop_new(&self, progress: &Progress) -> Result<(), String> {
        use std::os::unix::net::UnixStream;

        let mut observed: Vec<u32> = Vec::new();
        let initial_pid = service::service_pid(self.label).ok().flatten();
        record_new_pid(&mut observed, initial_pid, progress.handoff.pid);
        let socket = self.socket();
        let need_stop = initial_pid.is_some()
            || service::is_loaded(self.label).unwrap_or(false)
            || UnixStream::connect(&socket).is_ok();
        if need_stop {
            if let Err(e) = service::stop(self.label, self.stop_wait()) {
                note(&format!(
                    "stop during rollback: {e}; waiting for the daemon to exit"
                ));
            }
        }
        let limit = self.stop_wait();
        poll(limit, Duration::from_millis(500), || {
            let live_pid = service::service_pid(self.label)
                .map_err(|e| format!("cannot check service pid: {e}"))?;
            record_new_pid(&mut observed, live_pid, progress.handoff.pid);
            if let Some(pid) = live_pid {
                return Err(format!("service still reports pid {pid}"));
            }
            if service::is_loaded(self.label)
                .map_err(|e| format!("cannot check service state: {e}"))?
            {
                return Err(format!("service {} is still loaded", self.label));
            }
            if let Some(&pid) = observed.iter().find(|&&pid| procs::alive(pid)) {
                return Err(format!("pid {pid} still runs"));
            }
            if UnixStream::connect(&socket).is_ok() {
                return Err("socket still answers".into());
            }
            Ok(())
        })
        .map_err(|e| {
            format!(
                "Rollback could not stop the new daemon: {e} after {} seconds",
                limit.as_secs()
            )
        })
    }

    /// Verify the old build after its start. When it does not verify, ask the service
    /// manager once more to run the job and verify again, so a rollback does not leave the
    /// service down while a start can still bring it up. Nothing is killed.
    fn verify_old(&self, progress: &Progress) -> Result<u32, String> {
        // The old build's own program checks the old daemon; it polls for up to 180 s.
        let verify = || {
            let reply = self.check_after(&progress.old_program, progress, &self.from, false)?;
            match (reply.ok, reply.pid) {
                (true, Some(pid)) => Ok(pid),
                (true, None) => Err("the old build's check replied without a pid".to_owned()),
                (false, _) => Err(reply.message),
            }
        };
        let first = match verify() {
            Ok(pid) => return Ok(pid),
            Err(e) => e,
        };
        note(&format!(
            "the old build did not verify: {first}; starting the job again"
        ));
        if let Err(e) = service::kickstart(self.label) {
            return Err(format!("{first}; the second start failed: {e}"));
        }
        verify().map_err(|e| format!("{e}, also after a second start"))
    }

    /// Start the job. A start that fails while the job already runs a live process counts
    /// as started; the verify that follows checks what runs.
    fn start_old(&self) -> Result<(), String> {
        let Err(e) = service::start(self.label) else {
            return Ok(());
        };
        let runs = service::service_pid(self.label)
            .ok()
            .flatten()
            .is_some_and(procs::alive);
        if runs {
            note(&format!("{e}; the job runs already"));
            Ok(())
        } else {
            Err(e)
        }
    }
}

fn record_new_pid(observed: &mut Vec<u32>, pid: Option<u32>, old_pid: u32) {
    let Some(pid) = pid.filter(|&pid| pid != old_pid) else {
        return;
    };
    if !observed.contains(&pid) {
        observed.push(pid);
    }
}
