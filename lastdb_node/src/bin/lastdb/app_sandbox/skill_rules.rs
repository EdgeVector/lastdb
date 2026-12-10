//! Allow reading publisher guidance without exposing its app's install files.

use std::path::Path;

use super::paths::regex_escape_path;

pub(super) fn append(rules: &mut Vec<String>, escaped_apps_root: &str) -> Result<(), String> {
    let app = format!("{escaped_apps_root}/[a-z0-9-]+");
    let version = format!("{app}/versions/[0-9a-f]+-[0-9]+");
    let export = regex_escape_path(Path::new(crate::app_registry_index::skill_exports::FILE))?;
    rules.push(format!(
        "(allow file-read-metadata (regex #\"^{app}(/versions)?$\"))"
    ));
    rules.push(format!("(allow file-read* (regex #\"^{app}/current$\"))"));
    rules.push(format!(
        "(allow file-read-metadata (regex #\"^{version}$\"))"
    ));
    rules.push(format!(
        "(allow file-read* (regex #\"^{version}/{export}$\"))"
    ));
    Ok(())
}
