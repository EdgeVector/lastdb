//! Read app-provided agent instructions without launching the app.

use std::path::Path;

use serde_json::json;

use super::{list_command, pin_app_env, print_pretty_json, AppSkillsCommand, CatalogSource};
use crate::app_registry_index::{skills, ListEntry, Resolution};

pub(super) fn run(home: &Path, action: AppSkillsCommand) -> Result<(), String> {
    match action {
        AppSkillsCommand::List { app_id, json } => {
            let (receipt, _, skills) = skills::installed(&app_id)?;
            print_list(&receipt.listing, &skills, json);
        }
        AppSkillsCommand::Show {
            app_id,
            skill,
            json,
        } => {
            let (receipt, source, skills) = skills::installed(&app_id)?;
            let entry = skills
                .into_iter()
                .find(|entry| entry.name == skill)
                .ok_or_else(|| format!("app '{app_id}' has no installed skill '{skill}'"))?;
            if json {
                print_pretty_json(&json!({
                    "app_id": app_id,
                    "app_version": receipt.version,
                    "sha": receipt.sha,
                    "skill": &entry,
                    "directory": source.join("skills").join(&entry.name),
                    "markdown": entry.markdown,
                }));
            } else {
                print!("{}", entry.markdown);
            }
        }
        AppSkillsCommand::Catalog {
            app_id,
            source,
            json,
        } => {
            let resolution = catalog_resolution(home, &app_id, &source)?;
            let skills = skills::catalog(&resolution)?;
            print_list(&resolution.entry, &skills, json);
        }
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
    if json {
        print_pretty_json(&json!({
            "app_id": entry.app_id,
            "app_version": entry.app_version,
            "sha": entry.sha,
            "skills": skills,
        }));
    } else if skills.is_empty() {
        println!(
            "{} {} declares no agent skills.",
            entry.app_id, entry.app_version
        );
    } else {
        for skill in skills {
            println!("{}\t{}", skill.name, skill.description);
        }
    }
}
