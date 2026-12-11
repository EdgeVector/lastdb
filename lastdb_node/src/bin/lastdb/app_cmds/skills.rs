//! Read app-provided agent instructions without launching the app.

use crate::app_registry_index::managed::ReceiptExt;
use std::path::{Path, PathBuf};

use serde::Serialize;

use super::{list_command, pin_app_env, print_pretty_json, AppSkillsCommand, CatalogSource};
use crate::app_registry_index::{skill_exports, skills, ListEntry, Resolution};

pub(crate) fn run(data_dir: Option<PathBuf>, action: AppSkillsCommand) -> Result<(), String> {
    let sandboxed = crate::app_sandbox::caller_is_sandboxed();
    match action {
        AppSkillsCommand::List {
            app_id: Some(app_id),
            json,
        } => {
            if sandboxed {
                print_app(&exported(&app_id)?.summary(), json);
            } else {
                let (receipt, _, skills) = skills::installed(&app_id)?;
                print_list(&receipt.entry(), &skills, json);
            }
        }
        AppSkillsCommand::List { app_id: None, json } => {
            let apps = if sandboxed {
                skill_exports::discover()?
            } else {
                skills::discover()?
            };
            if json {
                print_pretty_json(&apps);
            } else {
                for app in apps {
                    for skill in app.skills {
                        println!("{}\t{}\t{}", app.app_id, skill.name, skill.description);
                    }
                }
            }
        }
        AppSkillsCommand::Show {
            app_id,
            skill,
            json,
        } => {
            if sandboxed {
                return show_exported(&app_id, &skill, json);
            }
            let (receipt, source, skills) = skills::installed(&app_id)?;
            if receipt.inactive {
                return Err(format!("app '{app_id}' is inactive"));
            }
            let entry = skills
                .into_iter()
                .find(|entry| entry.details.name == skill)
                .ok_or_else(|| format!("app '{app_id}' has no installed skill '{skill}'"))?;
            if json {
                print_pretty_json(&SkillShowOutput {
                    app_id: &app_id,
                    app_version: &receipt.version,
                    directory: Some(source.join("skills").join(&entry.details.name)),
                    markdown: &entry.markdown,
                    sha: &receipt.sha,
                    skill: &entry.details,
                });
            } else {
                print!("{}", entry.markdown);
            }
        }
        AppSkillsCommand::Catalog {
            app_id,
            source,
            json,
        } => {
            let home = lastdb_node::host::resolve_home(data_dir)?;
            let resolution = catalog_resolution(&home, &app_id, &source)?;
            let skills = skills::catalog(&resolution)?;
            print_list(&resolution.entry, &skills, json);
        }
    }
    Ok(())
}

/// What `lastdb app skills show --json` prints. Fields are in sorted order, the key order the
/// output had when it was built as a JSON object. `directory` is null for a skill read from a
/// sandbox export.
#[derive(Serialize)]
struct SkillShowOutput<'a> {
    app_id: &'a str,
    app_version: &'a str,
    directory: Option<PathBuf>,
    markdown: &'a str,
    sha: &'a str,
    skill: &'a skills::SkillDetails,
}

fn exported(app_id: &str) -> Result<skill_exports::Export, String> {
    skill_exports::installed(app_id)?
        .ok_or_else(|| format!("app '{app_id}' has no available agent skill export"))
}

fn show_exported(app_id: &str, name: &str, json: bool) -> Result<(), String> {
    let export = exported(app_id)?;
    let skill = export
        .skills
        .iter()
        .find(|entry| entry.details.name == name)
        .ok_or_else(|| format!("app '{app_id}' has no installed skill '{name}'"))?;
    if json {
        print_pretty_json(&SkillShowOutput {
            app_id: &export.app_id,
            app_version: &export.app_version,
            directory: None,
            markdown: &skill.markdown,
            sha: &export.sha,
            skill: &skill.details,
        });
    } else {
        print!("{}", skill.markdown);
    }
    Ok(())
}

fn catalog_resolution(
    home: &Path,
    app_id: &str,
    src: &CatalogSource,
) -> Result<Resolution, String> {
    pin_app_env(home, src.env.as_deref())?;
    let (catalog, entry) = list_command::catalog_release(home, app_id, src)?;
    let tarball = catalog
        .list
        .tarballs
        .get(&app_identity_crypto::tarball_key(&entry.app_id, &entry.sha))
        .cloned();
    let index = catalog
        .location
        .describe_interface(&entry.channel, entry.api_version);
    Ok(Resolution {
        entry,
        index,
        raw_base: catalog.location.raw_url_base().map(str::to_owned),
        trust: catalog.trust,
        tarball,
        key_rotations: catalog.list.key_rotations,
        revocations: catalog.list.revocations,
    })
}

fn print_list(entry: &ListEntry, skills: &[skills::Skill], json: bool) {
    print_app(
        &skills::AppSkills {
            app_id: entry.app_id.clone(),
            app_version: entry.app_version.clone(),
            sha: entry.sha.clone(),
            skills: skills.iter().map(|skill| skill.details.clone()).collect(),
        },
        json,
    );
}

fn print_app(app: &skills::AppSkills, json: bool) {
    if json {
        print_pretty_json(app);
    } else if app.skills.is_empty() {
        println!(
            "{} {} declares no agent skills.",
            app.app_id, app.app_version
        );
    } else {
        for skill in &app.skills {
            println!("{}\t{}", skill.name, skill.description);
        }
    }
}
