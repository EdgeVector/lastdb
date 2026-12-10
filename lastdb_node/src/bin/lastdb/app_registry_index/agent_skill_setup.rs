//! Register LastDB's built-in skills for local agents on the main home.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

const BUILT_IN_SKILLS: &[(&str, &[u8])] = &[
    ("lastdb-apps", include_bytes!("use_lastdb_apps.md")),
    (
        "lastdb-data",
        include_bytes!("builtin_skills/lastdb-data/SKILL.md"),
    ),
    (
        "lastdb-dev",
        include_bytes!("builtin_skills/lastdb-dev/SKILL.md"),
    ),
];

pub(crate) fn skill_directories(
    home: &Path,
) -> impl Iterator<Item = (PathBuf, &'static [u8])> + '_ {
    [".agents/skills", ".claude/skills"]
        .into_iter()
        .flat_map(move |root| {
            BUILT_IN_SKILLS
                .iter()
                .map(move |&(name, bytes)| (home.join(root).join(name), bytes))
        })
}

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
    for (directory, bytes) in skill_directories(&user_home) {
        if let Err(error) = install(&directory, bytes) {
            eprintln!(
                "warning: could not register LastDB skill in {}: {error}",
                directory.display()
            );
        }
    }
}

fn install(directory: &Path, bytes: &[u8]) -> Result<(), String> {
    let target = directory.join("SKILL.md");
    match fs::symlink_metadata(&target) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.to_string()),
    }
    fs::create_dir_all(directory).map_err(|error| error.to_string())?;
    match crate::write_new_private_file(&target, bytes, "LastDB skill") {
        Err(_) if target.symlink_metadata().is_ok() => Ok(()),
        result => result,
    }
}
