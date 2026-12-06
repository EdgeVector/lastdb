//! Publisher-signed dependency requirements, using npm's version-range grammar.

use std::collections::BTreeMap;

pub use exemem_cloud_api::registry::Dependencies;
use exemem_cloud_api::registry::VersionedInterfaceListEntry;

/// Validate a dependency declaration without adding policy to its wire DTO.
pub trait DependencyDeclaration {
    /// Validated npm requirements for one app declaration.
    fn requirements(&self, app_id: &str) -> Result<BTreeMap<String, String>, String>;
    /// Whether the declaration requires a version-aware catalogue.
    fn is_versioned(&self) -> bool;
}

/// Read validated requirements from a signed canonical listing.
pub trait DependencyRequirements {
    /// Validated npm requirements; historical absence means no declared dependencies.
    fn dependency_requirements(&self) -> Result<BTreeMap<String, String>, String>;
}

impl DependencyRequirements for VersionedInterfaceListEntry {
    fn dependency_requirements(&self) -> Result<BTreeMap<String, String>, String> {
        self.dependencies.as_ref().map_or_else(
            || Ok(BTreeMap::new()),
            |deps| deps.requirements(&self.app_id),
        )
    }
}

impl DependencyDeclaration for Dependencies {
    /// Validate app ids, uniqueness, size and every npm range before use.
    fn requirements(&self, app_id: &str) -> Result<BTreeMap<String, String>, String> {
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
    fn is_versioned(&self) -> bool {
        matches!(self, Self::Ranges(_))
    }
}

/// Return whether `value` is a strict SemVer 2.0.0 release version accepted by npm ranges,
/// rejecting `+build` metadata so release versions remain unambiguous.
#[must_use]
pub fn valid_app_version(value: &str) -> bool {
    !value.is_empty()
        && value.as_bytes()[0].is_ascii_digit()
        && !value.contains('+')
        && node_semver::Version::parse(value).is_ok()
}

/// Compare two SemVer release versions by SemVer 2.0.0 precedence (ignoring build metadata).
pub fn compare_versions(left: &str, right: &str) -> Result<std::cmp::Ordering, String> {
    let left = node_semver::Version::parse(left)
        .map_err(|e| format!("invalid release version '{left}': {e}"))?;
    let right = node_semver::Version::parse(right)
        .map_err(|e| format!("invalid release version '{right}': {e}"))?;
    Ok(left.cmp(&right))
}

/// Check whether `version` satisfies a dependency requirement.
///
/// Legacy unversioned dependency arrays accept any valid SemVer release version,
/// including prereleases on `next`; versioned npm ranges use strict npm matching.
pub fn dependency_satisfies(version: &str, range: &str, legacy: bool) -> Result<bool, String> {
    let version = node_semver::Version::parse(version)
        .map_err(|e| format!("invalid dependency release version '{version}': {e}"))?;
    if legacy {
        return Ok(true);
    }
    let range = node_semver::Range::parse(range)
        .map_err(|e| format!("invalid npm dependency range '{range}': {e}"))?;
    Ok(range.satisfies(&version))
}

/// Match a release against npm ranges, including caret, tilde and prerelease rules.
pub fn npm_satisfies(version: &str, range: &str) -> Result<bool, String> {
    dependency_satisfies(version, range, false)
}
