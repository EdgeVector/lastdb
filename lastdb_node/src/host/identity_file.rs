//! Where the node seed comes from when a home boots.
//!
//! The shipping daemon reads `identity.key`, or creates it on an empty home.
//! An embedded phone passes the seed the host kept (the iOS Keychain). That
//! path does not write the file.

use std::io::Write;
use std::path::Path;

use fold_db::security::Ed25519KeyPair;
use zeroize::Zeroizing;

use super::IDENTITY_KEY_FILE;

/// The seed to boot with, and whether this process just created `identity.key`.
pub(super) fn load(
    home: &Path,
    provided: Option<Zeroizing<[u8; 32]>>,
) -> Result<(Zeroizing<[u8; 32]>, bool), String> {
    match provided {
        Some(seed) => accept_provided(home, seed),
        None => load_or_generate(home),
    }
}

/// Use the host's seed. A home that already has a different `identity.key`
/// is refused. A home with no file keeps it that way: the host stores the seed.
/// A home with no registry is new, so its recovery phrase is available once.
/// Pairing and restore install a registry before the host opens the home.
fn accept_provided(
    home: &Path,
    seed: Zeroizing<[u8; 32]>,
) -> Result<(Zeroizing<[u8; 32]>, bool), String> {
    Ed25519KeyPair::from_secret_key(seed.as_ref())
        .map_err(|error| format!("the supplied node seed is not valid: {error}"))?;
    if let Some(existing) = crate::offline_home::read_home_identity_seed(home)? {
        if existing.as_ref() != seed.as_ref() {
            return Err("the supplied seed does not match identity.key".into());
        }
        return Ok((seed, false));
    }
    let registry = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(disk_format::layout::REGISTRY_FILE);
    let fresh = match registry.symlink_metadata() {
        Ok(_) => false,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => return Err(format!("cannot inspect the home registry: {error}")),
    };
    Ok((seed, fresh))
}

/// Load the node seed, or create `identity.key` on an empty home.
///
/// The seed stays in that file. The only sanctioned copy that leaves the device
/// is [`crate::pairing`], sealed to a one-time key. Pairing does not add a
/// revocation command: publisher, developer, and app keys still revoke through
/// `lastdb app revoke`, `lastdb app publish-key revoke`, and
/// `lastdb cloud developer-key revoke`.
fn load_or_generate(home: &Path) -> Result<(Zeroizing<[u8; 32]>, bool), String> {
    if let Some(seed) = crate::offline_home::read_home_identity_seed(home)? {
        return Ok((seed, false));
    }
    let pair =
        Ed25519KeyPair::generate().map_err(|e| format!("identity generation failed: {e}"))?;
    let seed = Zeroizing::new(pair.secret_key_bytes());
    std::fs::create_dir_all(home)
        .map_err(|e| format!("failed to create node home {}: {e}", home.display()))?;
    let key_path = home.join(IDENTITY_KEY_FILE);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use os_compat::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    opts.open(&key_path)
        .and_then(|mut f| f.write_all(seed.as_ref()).and_then(|()| f.sync_all()))
        .map_err(|e| format!("failed to write {}: {e}", key_path.display()))?;
    Ok((seed, true))
}

/// Prepare the identity before marking a fresh DEV home, preserving the
/// recovery-phrase notification that the subsequent boot would have made.
#[cfg(feature = "direct-r2-dev")]
pub(crate) fn prepare_direct(
    home: &Path,
    provided: Option<&[u8; 32]>,
) -> Result<Zeroizing<[u8; 32]>, String> {
    let provided = provided.map(|seed| Zeroizing::new(*seed));
    let (seed, fresh) = load(home, provided)?;
    if fresh {
        #[cfg(feature = "embedded")]
        super::recovery::note_unconfirmed(home);
        #[cfg(not(feature = "embedded"))]
        super::recovery::emit_fresh_recovery_phrase(&portable_formats::recovery::phrase(&seed));
    }
    Ok(seed)
}
