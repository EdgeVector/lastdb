//! The sandbox-visible projection contains only publisher-declared agent skills.
//! Other source files, install receipts, and all app data keep their existing access.

use std::fs;
use std::path::Path;

use lastdb_api::cli::app_local::{AppSkillJson, AppSkillsJson};
use disk_format::dto_home::{AgentSkillFile, AgentSkillsFile};

use super::{dependency_state, managed, read_checkout_manifest, skills, str_err};

pub(crate) const FILE: &str = disk_format::layout::AGENT_SKILLS_FILE;

pub(crate) struct ExportedSkill {
    pub(crate) details: AppSkillJson,
    pub(crate) markdown: String,
}

/// The agent skills of one installed app version. The file holds it as
/// `disk_format::dto_home::AgentSkillsFile`.
pub(crate) struct Export {
    pub(crate) app_id: String,
    pub(crate) app_version: String,
    pub(crate) sha: String,
    pub(crate) skills: Vec<ExportedSkill>,
}

impl Export {
    fn to_disk(&self) -> AgentSkillsFile {
        let skill = |entry: &ExportedSkill| AgentSkillFile {
            name: entry.details.name.clone(),
            path: entry.details.path.clone(),
            description: entry.details.description.clone(),
            markdown: entry.markdown.clone(),
        };
        AgentSkillsFile {
            app_id: self.app_id.clone(),
            app_version: self.app_version.clone(),
            sha: self.sha.clone(),
            skills: self.skills.iter().map(skill).collect(),
        }
    }

    fn from_disk(file: AgentSkillsFile) -> Self {
        let skill = |entry: AgentSkillFile| ExportedSkill {
            details: AppSkillJson {
                name: entry.name,
                path: entry.path,
                description: entry.description,
            },
            markdown: entry.markdown,
        };
        Self {
            app_id: file.app_id,
            app_version: file.app_version,
            sha: file.sha,
            skills: file.skills.into_iter().map(skill).collect(),
        }
    }

    pub(crate) fn summary(&self) -> AppSkillsJson {
        AppSkillsJson {
            app_id: self.app_id.clone(),
            app_version: self.app_version.clone(),
            sha: self.sha.clone(),
            skills: self
                .skills
                .iter()
                .map(|entry| entry.details.clone())
                .collect(),
        }
    }
}

// Called on the staging directory before it becomes an installed version.
pub(super) fn stage(dir: &Path, receipt: &managed::ManagedAppReceiptFile) {
    if let Err(error) = write(dir, receipt) {
        eprintln!(
            "warning: app '{}' agent skills are unavailable: {error}",
            receipt.app_id
        );
    }
}

fn write(dir: &Path, receipt: &managed::ManagedAppReceiptFile) -> Result<(), String> {
    if receipt.inactive || dir.join(FILE).exists() {
        return Ok(());
    }
    let source = dir.join("source");
    let manifest = super::managed_manifest::parse_manifest(&read_checkout_manifest(&source)?)?;
    let skills = skills::read_verified(dir, &source, &receipt.sha, &manifest)?;
    if skills.is_empty() {
        return Ok(());
    }
    let out = Export {
        app_id: receipt.app_id.clone(),
        app_version: receipt.version.clone(),
        sha: receipt.sha.clone(),
        skills: skills
            .into_iter()
            .map(|skill| ExportedSkill {
                details: skill.details,
                markdown: skill.markdown,
            })
            .collect(),
    };
    let bytes = serde_json::to_vec(&out.to_disk()).map_err(str_err)?;
    crate::write_new_private_file(&dir.join(FILE), &bytes, "agent skill export")
}

/// Populate exports for installations that predate the projection.
pub(crate) fn backfill() -> Result<(), String> {
    if !managed::apps_root()?.is_dir() {
        return Ok(());
    }
    let _apps_lock = dependency_state::lock()?;
    for (id, receipt) in dependency_state::installed_quiet()? {
        if receipt.inactive {
            continue;
        }
        let root = managed::app_root(&id)?;
        let current = root.join("current");
        if current.join(FILE).exists() {
            continue;
        }
        let Ok(_app_lock) = managed::lock(&root) else {
            continue;
        };
        if let Ok(version) = current.canonicalize() {
            match managed::receipt(&version) {
                Ok(receipt) => stage(&version, &receipt),
                Err(error) => eprintln!("warning: cannot refresh skills for '{id}': {error}"),
            }
        }
    }
    Ok(())
}

pub(super) fn remove(dir: &Path) -> Result<(), String> {
    match fs::remove_file(dir.join(FILE)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result.map_err(str_err),
    }
}

pub(crate) fn installed(app: &str) -> Result<Option<Export>, String> {
    let root = managed::app_root(app)?;
    let raw = match fs::read(root.join("current").join(FILE)) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(str_err(error)),
    };
    let export = Export::from_disk(serde_json::from_slice(&raw).map_err(str_err)?);
    if export.app_id != app {
        return Err("agent skill export names another app".into());
    }
    Ok(Some(export))
}

pub(crate) fn discover() -> Result<Vec<AppSkillsJson>, String> {
    let root = managed::apps_root()?;
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(str_err(error)),
    };
    let mut apps = Vec::new();
    for entry in entries {
        let entry = entry.map_err(str_err)?;
        let Ok(app) = entry.file_name().into_string() else {
            continue;
        };
        if !super::valid_app_id(&app) {
            continue;
        }
        match installed(&app) {
            Ok(Some(export)) => apps.push(export.summary()),
            Ok(None) => {}
            Err(error) => eprintln!("warning: cannot discover skills for '{app}': {error}"),
        }
    }
    apps.sort_by(|left, right| left.app_id.cmp(&right.app_id));
    Ok(apps)
}
