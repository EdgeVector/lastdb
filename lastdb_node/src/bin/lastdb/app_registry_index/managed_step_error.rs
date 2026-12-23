//! What a failed install step says about itself.

use std::path::Path;

use super::{InstallStep, StepInvoke, StepPhase};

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
