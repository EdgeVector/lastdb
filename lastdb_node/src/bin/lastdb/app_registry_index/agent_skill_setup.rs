//! Register the built-in app discovery skill for local agents on the main home.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

const DISCOVERY_SKILL: &[u8] = include_bytes!("use_lastdb_apps.md");

pub(crate) fn register(node_home: &Path) {
    if crate::app_sandbox::caller_is_sandboxed() {
        return;
    }
    if let Err(error) = crate::app_registry_index::skill_exports::backfill() {
        eprintln!("warning: could not refresh installed app skills: {error}");
    }
    let Some(user_home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return;
    };
    let Ok(node_home) = node_home.canonicalize() else {
        return;
    };
    if user_home.join(".lastdb").canonicalize().ok().as_ref() != Some(&node_home) {
        return;
    }
    for root in [".agents/skills", ".claude/skills"] {
        let directory = user_home.join(root).join("lastdb-apps");
        if let Err(error) = install(&directory) {
            eprintln!("warning: could not register LastDB app discovery in {root}: {error}");
        }
    }
}

fn install(directory: &Path) -> Result<(), String> {
    let target = directory.join("SKILL.md");
    match fs::symlink_metadata(&target) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.to_string()),
    }
    fs::create_dir_all(directory).map_err(|error| error.to_string())?;
    match crate::write_new_private_file(&target, DISCOVERY_SKILL, "LastDB discovery skill") {
        Err(_) if target.symlink_metadata().is_ok() => Ok(()),
        result => result,
    }
}
