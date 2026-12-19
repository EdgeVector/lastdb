//! Register LastDB's built-in skills for local agents on the main home.

use fold_db::hex::sha256_hex;
use lastdb_node::offline_home::{open_directory, Directory, DIR_FLAGS};
use rustix::fs::{mkdirat, openat, Mode};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

pub(crate) struct Skill {
    name: &'static str,
    markdown: &'static str,
    // Exact copies installed before the checksum footer (#2373, #2383 and #2672).
    // Never learn an initial checksum from a user's file.
    legacy: &'static [&'static str],
}

const BUILT_IN_SKILLS: &[Skill] = &[
    Skill {
        name: "lastdb-apps",
        markdown: include_str!("use_lastdb_apps.md"),
        legacy: &["f2b29649435fc7c8234a281d2aede448576ec0e52d4affaf4946ebd32ac4dda7"],
    },
    Skill {
        name: "lastdb-data",
        markdown: include_str!("builtin_skills/lastdb-data/SKILL.md"),
        legacy: &[
            "e608b4a93fe1b32c2c6e3ecfe6e7206791c1cb6deed9a8079a78999c6c4a09b8",
            "34d38fd0c5c97ffd9002b3e8f82294fc43969b6fd030df1eb7cb498a3ec178f5",
        ],
    },
    Skill {
        name: "lastdb-dev",
        markdown: include_str!("builtin_skills/lastdb-dev/SKILL.md"),
        legacy: &["7bbcf5217388ab5ca2b12055fbf2ef4b92549d5cb14c3cd6d248c0e0487dbf73"],
    },
];

const ROOTS: [&str; 2] = [".agents", ".claude"];

pub(crate) fn skill_directories(
    home: &Path,
) -> impl Iterator<Item = (PathBuf, &'static Skill)> + '_ {
    ROOTS.into_iter().flat_map(move |root| {
        BUILT_IN_SKILLS
            .iter()
            .map(move |skill| (home.join(root).join("skills").join(skill.name), skill))
    })
}

pub(crate) fn register(node_home: &Path) {
    if crate::app_sandbox::caller_is_sandboxed() {
        return;
    }
    if let Err(error) = crate::app_registry_index::skill_exports::backfill() {
        eprintln!("warning: could not refresh installed app skills: {error}");
    }
    install_builtins(node_home, false);
}

pub(crate) fn refresh_after_upgrade(node_home: &Path) {
    if !crate::app_sandbox::caller_is_sandboxed() {
        install_builtins(node_home, true);
    }
}

fn install_builtins(node_home: &Path, upgrade: bool) {
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return;
    };
    let (Ok(home), Ok(node_home)) = (home.canonicalize(), node_home.canonicalize()) else {
        return;
    };
    if home.join(".lastdb").canonicalize().ok().as_ref() != Some(&node_home) {
        return;
    }
    for (path, skill) in skill_directories(&home) {
        if let Err(error) = skill.install(&home, &path, upgrade) {
            eprintln!(
                "warning: could not install LastDB skill in {}: {error}",
                path.display()
            );
        }
    }
}

impl Skill {
    // Keep the version and checksum in the same atomic write as the Markdown.
    fn rendered(&self) -> String {
        let build = lastdb_node::version::build_version();
        let body = format!("{}\n<!-- LastDB {} {build}", self.markdown, self.name);
        let digest = sha256_hex(&body);
        format!("{body} sha256={digest} -->\n")
    }

    fn unchanged(&self, bytes: &[u8]) -> bool {
        if self.legacy.contains(&sha256_hex(bytes).as_str()) || bytes == self.markdown.as_bytes() {
            return true;
        }
        let Some((body, digest)) = std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.strip_suffix(" -->\n"))
            .and_then(|s| s.rsplit_once(" sha256="))
        else {
            return false;
        };
        body.rsplit_once('\n').is_some_and(|(_, footer)| {
            footer.starts_with(&format!("<!-- LastDB {} ", self.name)) && sha256_hex(body) == digest
        })
    }

    fn install(&self, home: &Path, path: &Path, upgrade: bool) -> io::Result<()> {
        let dir = skill_directory(home, path)?;
        let current = dir.read("SKILL.md")?;
        let expected = current.as_deref().map(Vec::as_slice);
        if expected.is_some_and(|bytes| !upgrade || !self.unchanged(bytes)) {
            return Ok(());
        }
        dir.publish("SKILL.md", expected, self.rendered().as_bytes())
    }
}

/// Create only missing directories below the resolved home. Never follow an
/// agent's symlink into another checkout, even when the skill is missing.
fn skill_directory(home: &Path, path: &Path) -> io::Result<Directory> {
    let mut parent = open_directory(home).map_err(io::Error::other)?;
    for component in path.strip_prefix(home).map_err(io::Error::other)? {
        match mkdirat(&parent, component, Mode::from_raw_mode(0o700)) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        parent = File::from(openat(&parent, component, DIR_FLAGS, Mode::empty())?);
    }
    Directory::open(path)
}
