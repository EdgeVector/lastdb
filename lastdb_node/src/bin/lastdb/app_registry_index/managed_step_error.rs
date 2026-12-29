//! What a failed install step says about itself.

use std::path::Path;

use super::{InstallStep, StepInvoke, StepPhase};

/// Why a step failed. A step that ran out of time says nothing about the app: a busy machine
/// does the same to a healthy one.
pub(in super::super) enum StepError {
    TimedOut(String),
    Failed(String),
}

impl StepError {
    pub(in super::super) fn timed_out(&self) -> bool {
        matches!(self, Self::TimedOut(_))
    }
}

impl From<String> for StepError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<StepError> for String {
    fn from(error: StepError) -> Self {
        match error {
            StepError::TimedOut(message) | StepError::Failed(message) => message,
        }
    }
}

/// The app, the phase and the whole command of a step, for an error.
pub(super) fn describe(invoke: &StepInvoke<'_>, step: &InstallStep) -> String {
    let phase = match invoke.phase {
        StepPhase::Prepare => "prepare",
        StepPhase::Registered => "probe or post_install",
        StepPhase::Uninstall => "uninstall",
    };
    format!(
        "app '{}', {phase} step `{}`",
        invoke.app,
        step.argv.join(" ")
    )
}

/// Refuse a step whose program is a bare name that no directory of `PATH` holds. A name with
/// a slash is a path, and the spawn reports it.
pub(super) fn require_program(
    invoke: &StepInvoke<'_>,
    step: &InstallStep,
    what: &str,
) -> Result<(), String> {
    let program = step.argv[0].as_str();
    if program.contains('/') || on_path(program, invoke.source) {
        return Ok(());
    }
    Err(format!(
        "install step {program} cannot run: the program '{program}' is not on PATH ({what})"
    ))
}

/// The step runs in the app source directory, so a relative or empty `PATH` entry is looked
/// up from there. An unset `PATH` is left to the spawn.
fn on_path(program: &str, source: &Path) -> bool {
    let Some(path) = std::env::var_os("PATH") else {
        return true;
    };
    std::env::split_paths(&path).any(|dir| source.join(dir).join(program).is_file())
}

/// Exit status 127 is the shell's "command not found".
pub(super) fn not_found_hint(code: Option<i32>) -> &'static str {
    if code == Some(127) {
        "; exit status 127 means a program this step runs is not on PATH"
    } else {
        ""
    }
}
