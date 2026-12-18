//! Local rollback protection for the DEV driver's authenticated navigation.
//! Retain only the two sealed responses, never cached provider write authority.

use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::path::Path;

use app_identity_crypto::VerifyingKey;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use relay_protocol::r2_sync::ObjectKey;
use relay_protocol::MANIFEST_LIMIT;
use serde::{Deserialize, Serialize};

use super::{lookup, verify_floor, Navigation, NavigationCache};
use crate::log_sync::personal::direct_turn::write_progress;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Sealed {
    roster: String,
    latest: Option<String>,
}

impl Sealed {
    pub(super) fn new(roster: &[u8], latest: Option<&[u8]>) -> Self {
        Self {
            roster: URL_SAFE_NO_PAD.encode(roster),
            latest: latest.map(|bytes| URL_SAFE_NO_PAD.encode(bytes)),
        }
    }

    // Recheck under a stable sibling lock. A delayed read from a second
    // coordinator must not overwrite a newer floor after the first exits.
    pub(super) fn advance(
        &self,
        path: &Path,
        next: &Navigation,
        cache: &NavigationCache,
        key: &[u8; 32],
        owner: &VerifyingKey,
    ) -> Result<(), String> {
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.with_extension("navigation-lock"))
            .map_err(|_| "cannot open direct R2 navigation lock")?;
        lock.try_lock()
            .map_err(|_| "cannot lock direct R2 navigation floor")?;
        if let Some(prior) = Self::load(path)? {
            // Exact equality with the freshly authenticated response suffices.
            if prior == *self {
                return Ok(());
            }
            if lookup::is_directory(&decode(&prior.roster)?)
                != lookup::is_directory(&decode(&self.roster)?)
            {
                return Err("direct R2 registry format changed since the previous session".into());
            }
            verify_floor(&prior.open(cache, key, owner)?, next)?;
        }
        let bytes = serde_json::to_vec(self).map_err(|_| "cannot encode direct R2 floor")?;
        write_progress(path, &bytes)
    }

    fn open(
        &self,
        cache: &NavigationCache,
        key: &[u8; 32],
        owner: &VerifyingKey,
    ) -> Result<Navigation, String> {
        let streams = ObjectKey::streams(&cache.owner, &cache.database)?;
        let pointer = ObjectKey::latest(&cache.owner, &cache.database)?;
        let roster = lookup::roster(&decode(&self.roster)?, &streams, key, owner)?;
        let latest = self
            .latest
            .as_ref()
            .map(|sealed| lookup::latest(&decode(sealed)?, &pointer, key, owner))
            .transpose()?;
        Ok(Navigation {
            roster,
            latest,
            roster_etag: None,
        })
    }

    fn load(path: &Path) -> Result<Option<Self>, String> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("cannot open direct R2 navigation floor".into()),
        };
        let bound = MANIFEST_LIMIT * 3 + 4096;
        let mut bytes = Vec::new();
        file.take(bound + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read direct R2 navigation floor")?;
        if bytes.len() as u64 > bound {
            return Err("oversized direct R2 navigation floor".into());
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| "invalid direct R2 navigation floor".into())
    }
}

fn decode(value: &str) -> Result<Vec<u8>, String> {
    let bytes = URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| "invalid direct R2 navigation ciphertext")?;
    if bytes.len() as u64 > MANIFEST_LIMIT {
        return Err("oversized direct R2 navigation ciphertext".into());
    }
    Ok(bytes)
}
