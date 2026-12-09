//! Agent instructions carried by an app's versioned source archive.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::managed;
use super::managed_tarball::{self, TarballManifest, TARBALL_MANIFEST_FILE};
use super::managed_tarball_extract::EntryKind;
use super::{read_checkout_manifest, str_err, Resolution};

const MAX_SKILLS: usize = 32;
const MAX_SKILL_BYTES: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    path: String,
    description: String,
}

#[derive(Serialize)]
pub(crate) struct Skill {
    pub(crate) name: String,
    pub(crate) path: String,
    pub(crate) description: String,
    #[serde(skip)]
    pub(crate) markdown: String,
}

pub(super) fn read(source: &Path, manifest: &Value) -> Result<Vec<Skill>, String> {
    let Some(value) = manifest.get("skills") else {
        return Ok(Vec::new());
    };
    let declarations: BTreeMap<String, Declaration> = serde_json::from_value(value.clone())
        .map_err(|e| format!("manifest skills must map names to path and description: {e}"))?;
    if declarations.len() > MAX_SKILLS {
        return Err(format!("manifest permits at most {MAX_SKILLS} skills"));
    }
    declarations
        .into_iter()
        .map(|(name, declaration)| read_skill(source, name, declaration))
        .collect()
}

fn read_skill(source: &Path, name: String, decl: Declaration) -> Result<Skill, String> {
    if name.is_empty()
        || name.len() > 64
        || name.split('-').any(str::is_empty)
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(format!("invalid skill name '{name}'"));
    }
    if decl.path != format!("skills/{name}/SKILL.md") {
        return Err(format!("skill '{name}' must use skills/{name}/SKILL.md"));
    }
    if decl.description.trim().is_empty()
        || decl.description.chars().count() > 1024
        || decl.description.chars().any(char::is_control)
    {
        return Err(format!(
            "skill '{name}' needs a description of 1–1024 characters"
        ));
    }
    let markdown = read_markdown(source, &decl.path).map_err(|e| format!("skill '{name}': {e}"))?;
    Ok(Skill {
        name,
        path: decl.path,
        description: decl.description,
        markdown,
    })
}

fn read_markdown(source: &Path, relative: &str) -> Result<String, String> {
    let path = source.join(relative);
    if !fs::symlink_metadata(&path).map_err(str_err)?.is_file()
        || fs::canonicalize(&path).map_err(str_err)?
            != fs::canonicalize(source).map_err(str_err)?.join(relative)
    {
        return Err(
            "SKILL.md must be a regular file inside the source tree without symlinks".into(),
        );
    }
    let mut markdown = String::new();
    fs::File::open(&path)
        .map_err(str_err)?
        .take(MAX_SKILL_BYTES + 1)
        .read_to_string(&mut markdown)
        .map_err(str_err)?;
    if markdown.len() as u64 > MAX_SKILL_BYTES {
        return Err("SKILL.md exceeds 64 KiB".into());
    }
    if markdown
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err("SKILL.md contains unsupported control characters".into());
    }
    let mut lines = markdown.lines();
    if lines.next() != Some("---") || !lines.any(|line| line == "---") {
        return Err("SKILL.md must start with YAML frontmatter".into());
    }
    Ok(markdown)
}

pub(crate) fn installed(
    app: &str,
) -> Result<(managed::ManagedReceipt, PathBuf, Vec<Skill>), String> {
    // Resolve current once so the receipt and skills come from the same version
    // even when an upgrade activates another release during this command.
    let version = managed::app_root(app)?
        .join("current")
        .canonicalize()
        .map_err(|e| format!("could not open the installed release of '{app}': {e}"))?;
    let receipt = managed::receipt(&version)?;
    let source = version.join("source").canonicalize().map_err(str_err)?;
    let manifest: Value =
        serde_json::from_slice(&read_checkout_manifest(&source)?).map_err(str_err)?;
    if receipt.app_id != app || manifest["app_id"].as_str() != Some(app) {
        return Err("installed manifest and receipt must identify the requested app".into());
    }
    let skills = read(&source, &manifest)?;
    if !skills.is_empty() {
        managed_tarball::verify_source(&source, &receipt.sha)?;
        verify_tracked(&version, &source, &skills)?;
    }
    Ok((receipt, source, skills))
}

fn verify_tracked(version: &Path, source: &Path, skills: &[Skill]) -> Result<(), String> {
    let receipt_path = version.join(TARBALL_MANIFEST_FILE);
    if receipt_path.exists() {
        let archive: TarballManifest =
            serde_json::from_slice(&fs::read(receipt_path).map_err(str_err)?).map_err(str_err)?;
        for skill in skills {
            let digest = fold_db::hex::sha256_hex(skill.markdown.as_bytes());
            if !archive.entries.iter().any(|entry| {
                entry.kind == EntryKind::File
                    && entry.path == skill.path
                    && entry.sha256.as_deref() == Some(digest.as_str())
            }) {
                return Err(format!(
                    "skill '{}' differs from the installed archive",
                    skill.name
                ));
            }
        }
    } else {
        for skill in skills {
            let output = Command::new("git")
                .arg("-C")
                .arg(source)
                .args(["show", &format!("HEAD:{}", skill.path)])
                .output()
                .map_err(str_err)?;
            if !output.status.success() || output.stdout != skill.markdown.as_bytes() {
                return Err(format!(
                    "skill '{}' differs from the installed commit",
                    skill.name
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn catalog(resolution: &Resolution) -> Result<Vec<Skill>, String> {
    managed_tarball::read_catalog_skills(resolution)
}
