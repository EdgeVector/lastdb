//! The newest active stable release on the signed node list, per target.
//!
//! An invite command names these entries. The owner's node has already verified
//! the list signature. The joiner checks the archive and binary hashes before
//! it runs a downloaded binary, then `require_verified_release` runs again
//! before the voucher is spent.

use std::path::Path;

use exemem_cloud_api::node_release::Binary;
use lastdb_node::profile::endpoints::Environment;

use super::fetch::{self, ListError};
use super::list::Release;
use super::state::Paths;

const CHANNEL: &str = "stable";
/// Apple silicon is the release target the signed channel still publishes.
const REQUIRED_TARGET: &str = "aarch64-apple-darwin";

/// One active stable release the install command may place.
pub(crate) struct SignedInstall {
    /// Release-list target, such as `aarch64-apple-darwin`.
    pub target: String,
    /// `https://github.com/EdgeVector/.../lastdb-<target>.tar.gz`.
    pub archive_url: String,
    /// Lowercase hex SHA-256 of the archive.
    pub archive_sha256: String,
    /// Exact archive size in bytes.
    pub archive_bytes: u64,
    /// Lowercase hex SHA-256 of `lastdb`.
    pub lastdb_sha256: String,
    /// Exact `lastdb` size in bytes.
    pub lastdb_size: u64,
    /// Lowercase hex SHA-256 of `lastdbd`.
    pub lastdbd_sha256: String,
    /// Exact `lastdbd` size in bytes.
    pub lastdbd_size: u64,
    /// `developer-id` or `none`, as the list records it.
    pub signing: String,
}

/// Active stable releases for every target whose signed list can be read.
/// Apple silicon is required. A missing Linux list is skipped.
pub(crate) fn signed_stable_releases(
    home: &Path,
    env: Environment,
) -> Result<Vec<SignedInstall>, String> {
    let paths = Paths::new(home);
    let mut found = Vec::new();
    for target in exemem_cloud_api::node_release::NODE_TARGETS {
        match fetch::load_channel_list(&paths, env, CHANNEL, target) {
            Ok(list) => push_active(&mut found, target, list.releases)?,
            Err(ListError::Unreachable(_)) if target != REQUIRED_TARGET => {
                // A Linux list may be unpublished. Apple silicon is required.
            }
            Err(err) => {
                return Err(format!("{}; the invite was not registered", err.message()));
            }
        }
    }
    if found.is_empty() {
        return Err(
            "the signed stable list has no active release; the invite was not registered".into(),
        );
    }
    Ok(found)
}

fn push_active(
    found: &mut Vec<SignedInstall>,
    target: &str,
    releases: Vec<Release>,
) -> Result<(), String> {
    let Some(release) = releases.into_iter().find(|release| release.active()) else {
        if target == REQUIRED_TARGET {
            return Err(
                "the signed stable list has no active Apple silicon release; the invite was not registered"
                    .into(),
            );
        }
        return Ok(());
    };
    let install = SignedInstall::from_release(target, &release)
        .map_err(|err| format!("{err}; the invite was not registered"))?;
    found.push(install);
    Ok(())
}

impl SignedInstall {
    fn from_release(target: &str, release: &Release) -> Result<Self, String> {
        let lastdb = named(release, "lastdb")?;
        let lastdbd = named(release, "lastdbd")?;
        Ok(Self {
            target: target.to_owned(),
            archive_url: release.archive_url.clone(),
            archive_sha256: release.archive_sha256.clone(),
            archive_bytes: release.archive_bytes,
            lastdb_sha256: lastdb.sha256.clone(),
            lastdb_size: lastdb.size,
            lastdbd_sha256: lastdbd.sha256.clone(),
            lastdbd_size: lastdbd.size,
            signing: release.signing.clone(),
        })
    }
}

fn named<'a>(release: &'a Release, name: &str) -> Result<&'a Binary, String> {
    let version = &release.version;
    release
        .binaries
        .iter()
        .find(|binary| binary.name == name)
        .ok_or_else(|| format!("release {version} does not name {name}"))
}
