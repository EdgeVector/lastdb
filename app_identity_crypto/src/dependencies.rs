//! Publisher-signed dependency requirements, using npm's version-range grammar.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Preserve the exact declaration shape when verifying historical signatures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Dependencies {
    /// Older declarations required presence but made no compatibility promise.
    Legacy(Vec<String>),
    /// Each app id maps to an npm-compatible version range.
    Ranges(BTreeMap<String, String>),
}

impl Dependencies {
    /// Validate app ids, uniqueness, size and every npm range before use.
    pub fn requirements(&self, app_id: &str) -> Result<BTreeMap<String, String>, String> {
        let requirements: BTreeMap<String, String> = match self {
            Self::Legacy(names) => {
                if !crate::valid_dependencies(app_id, names) {
                    return Err("dependencies contain an invalid, duplicate or self app id".into());
                }
                names
                    .iter()
                    .map(|name| (name.clone(), "*".into()))
                    .collect()
            }
            Self::Ranges(ranges) => ranges.clone(),
        };
        if requirements.len() > crate::MAX_DEPENDENCIES {
            return Err("dependencies exceed the maximum of 256 apps".into());
        }
        for (name, range) in &requirements {
            if !crate::valid_app_id(name) || name == app_id {
                return Err(format!("invalid dependency app id '{name}'"));
            }
            if range.trim().is_empty() || range.len() > 256 {
                return Err(format!(
                    "dependency '{name}' needs an npm range of 1 to 256 bytes"
                ));
            }
            node_semver::Range::parse(range)
                .map_err(|e| format!("invalid npm range for dependency '{name}': {e}"))?;
        }
        Ok(requirements)
    }

    /// Versioned declarations require the v2 catalogue; old clients cannot ignore them.
    #[must_use]
    pub const fn is_versioned(&self) -> bool {
        matches!(self, Self::Ranges(_))
    }
}

/// Match a release against npm ranges, including caret, tilde and prerelease rules.
pub fn npm_satisfies(version: &str, range: &str) -> Result<bool, String> {
    let version = node_semver::Version::parse(version)
        .map_err(|e| format!("invalid dependency release version '{version}': {e}"))?;
    let range = node_semver::Range::parse(range)
        .map_err(|e| format!("invalid npm dependency range '{range}': {e}"))?;
    Ok(range.satisfies(&version))
}
