//! Fetching and verifying the signed list: contract sections 2 and 4. The signature is
//! checked on the exact downloaded bytes before they are parsed.

use std::fs;
use std::time::Duration;

use app_identity_crypto::{key_id, verifying_key_from_base64, VerifyingKey};
use lastdb_cloud_api::registry::IndexSignatureEnvelope as Envelope;
use lastdb_node::profile::endpoints::{node_index_url_for, node_release_keys_for, Environment};

use super::list::{host_target, NodeList};
use super::state::Paths;

/// A reader takes at most `MAX_NODE_LIST_BYTES` (1 MiB) per object.
const MAX_OBJECT_BYTES: u64 = lastdb_cloud_api::node_release::MAX_NODE_LIST_BYTES;

/// How a verification can fail. A mismatch of the two objects is the writer's gap
/// between uploading `.json` and `.sig`, so the reader retries once.
pub(super) enum VerifyError {
    Mismatch(String),
    Bad(String),
}

/// The pinned keys of an environment. There is no override.
pub(super) fn pinned_keys(env: Environment) -> Result<Vec<VerifyingKey>, String> {
    let keys: Result<Vec<VerifyingKey>, String> = node_release_keys_for(env)
        .iter()
        .map(|raw| verifying_key_from_base64(raw).map_err(|e| format!("pinned key: {e}")))
        .collect();
    let keys = keys?;
    if keys.is_empty() || keys.len() > 2 {
        let message = "this build pins no node release key";
        let message = if keys.is_empty() {
            lastdb_node::profile::endpoints::note_rejected_dev_config(env, message)
        } else {
            message.to_owned()
        };
        return Err(message);
    }
    Ok(keys)
}

/// Verify the envelope over the exact bytes, then parse and validate them.
pub(super) fn verify_list(
    keys: &[VerifyingKey],
    bytes: &[u8],
    signature: &[u8],
    channel: &str,
    target: &str,
    env: Environment,
) -> Result<NodeList, VerifyError> {
    verify_list_inner(keys, bytes, signature, channel, target, env, true)
}

fn verify_list_inner(
    keys: &[VerifyingKey],
    bytes: &[u8],
    signature: &[u8],
    channel: &str,
    target: &str,
    env: Environment,
    check_expiry: bool,
) -> Result<NodeList, VerifyError> {
    if bytes.len() as u64 > MAX_OBJECT_BYTES || signature.len() as u64 > MAX_OBJECT_BYTES {
        return Err(VerifyError::Bad("the list is larger than 1 MiB".into()));
    }
    let envelope: Envelope = serde_json::from_slice(signature)
        .map_err(|e| VerifyError::Bad(format!("invalid list signature: {e}")))?;
    if envelope.alg != "ed25519" {
        return Err(VerifyError::Bad("the list signature is not ed25519".into()));
    }
    let key = keys
        .iter()
        .find(|k| key_id(k) == envelope.key_id)
        .ok_or_else(|| {
            VerifyError::Bad(format!(
                "the list is signed by key {}, which this build does not pin",
                envelope.key_id
            ))
        })?;
    let digest = fold_db::hex::sha256_hex(bytes);
    if envelope.payload_sha256 != digest {
        return Err(VerifyError::Mismatch(
            "the list and its signature do not describe the same bytes".into(),
        ));
    }
    app_identity_crypto::verify_labeled(
        key,
        &envelope.sig,
        lastdb_cloud_api::node_release::NODE_LIST_KIND,
        bytes,
    )
    .map_err(VerifyError::Bad)?;
    let list: NodeList = serde_json::from_slice(bytes)
        .map_err(|e| VerifyError::Bad(format!("invalid release list: {e}")))?;
    let valid = if check_expiry {
        super::list::validate_list(&list, channel, target, env.as_str())
    } else {
        super::list::validate_cached_list(&list, channel, target, env.as_str())
    };
    valid.map_err(VerifyError::Bad)?;
    Ok(list)
}

pub(super) enum ListError {
    /// The network or the bucket did not answer.
    Unreachable(String),
    /// A second mismatch of the list and its signature: no update this check.
    NoUpdate(String),
    /// A list that fails a rule, or a `seq` that went down.
    Refused(String),
}

impl ListError {
    pub(super) fn message(&self) -> &str {
        match self {
            Self::Unreachable(m) | Self::NoUpdate(m) | Self::Refused(m) => m,
        }
    }
}

/// Read the cached signed list for anti-rollback enforcement: ignores `expires_at`
/// so an expired cache still enforces `seq` monotonicity, and fails closed if cache
/// files are present but corrupt, half-written, or tampered with.
fn read_cache_for_rollback(
    paths: &Paths,
    keys: &[VerifyingKey],
    channel: &str,
    target: &str,
    env: Environment,
) -> Result<Option<(NodeList, Vec<u8>)>, ListError> {
    let (json, sig) = paths.cache_files(channel, target);
    let read_opt = |path: &std::path::Path| -> Result<Option<Vec<u8>>, ListError> {
        match fs::read(path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(ListError::Refused(format!(
                "cannot read cached release list {}: {e}",
                path.display()
            ))),
        }
    };
    match (read_opt(&json)?, read_opt(&sig)?) {
        (None, None) => Ok(None),
        (Some(bytes), Some(signature)) => {
            let list = verify_list_inner(keys, &bytes, &signature, channel, target, env, false)
                .map_err(|e| match e {
                    VerifyError::Mismatch(m) | VerifyError::Bad(m) => ListError::Refused(format!(
                        "cached release list failed verification (refusing to reset anti-rollback): {m}"
                    )),
                })?;
            Ok(Some((list, bytes)))
        }
        _ => Err(ListError::Refused(
            "cached release list is incomplete (missing .json or .sig); refusing to reset anti-rollback".into(),
        )),
    }
}

/// The last verified list, with no network. `None` when none was fetched.
pub(super) fn cached_list(paths: &Paths, env: Environment, channel: &str) -> Option<NodeList> {
    let target = host_target().ok()?;
    let keys = pinned_keys(env).ok()?;
    let (json, sig) = paths.cache_files(channel, target);
    let (bytes, signature) = (fs::read(json).ok()?, fs::read(sig).ok()?);
    verify_list(&keys, &bytes, &signature, channel, target, env).ok()
}

fn write_cache(
    paths: &Paths,
    channel: &str,
    target: &str,
    bytes: &[u8],
    sig: &[u8],
) -> Result<(), String> {
    let (json, sigfile) = paths.cache_files(channel, target);
    super::state::atomic_write(&json, bytes, 0o600)?;
    super::state::atomic_write(&sigfile, sig, 0o600)
}

/// Fetch, verify and cache the list of `channel` for this machine. The reader
/// refuses a `seq` below the cached one, and equal `seq` must be equal bytes.
pub(super) fn load_list(
    paths: &Paths,
    env: Environment,
    channel: &str,
) -> Result<NodeList, ListError> {
    let target = host_target().map_err(ListError::Refused)?;
    load_channel_list(paths, env, channel, target)
}

/// Fetch, verify and cache the list of `channel` for one release target.
pub(super) fn load_channel_list(
    paths: &Paths,
    env: Environment,
    channel: &str,
    target: &str,
) -> Result<NodeList, ListError> {
    let keys = pinned_keys(env).map_err(ListError::Refused)?;
    let base = node_index_url_for(env).trim_end_matches('/').to_owned();
    // HTTPS for the published tree; file:// for a CI-pinned local tree (same shape).
    if !(base.starts_with("https://") || base.starts_with("file://")) {
        let message = "the release list URL must use HTTPS or file://";
        let message = if base.is_empty() {
            lastdb_node::profile::endpoints::note_rejected_dev_config(env, message)
        } else {
            message.to_owned()
        };
        return Err(ListError::Refused(message));
    }
    let mut mismatch = String::new();
    for attempt in 0..2 {
        if attempt > 0 {
            std::thread::sleep(Duration::from_secs(2));
        }
        let (bytes, sig) = crate::block_on("release list", fetch_pair(&base, channel, target))
            .map_err(ListError::Unreachable)?;
        match verify_list(&keys, &bytes, &sig, channel, target, env) {
            Ok(list) => {
                if let Some((old, old_bytes)) =
                    read_cache_for_rollback(paths, &keys, channel, target, env)?
                {
                    if list.seq < old.seq {
                        return Err(ListError::Refused(format!(
                            "the list has seq {}, below the {} this install already verified",
                            list.seq, old.seq
                        )));
                    }
                    if list.seq == old.seq && old_bytes != bytes {
                        return Err(ListError::Refused(format!(
                            "two different lists carry seq {}",
                            list.seq
                        )));
                    }
                }
                write_cache(paths, channel, target, &bytes, &sig).map_err(ListError::Refused)?;
                return Ok(list);
            }
            Err(VerifyError::Mismatch(m)) => mismatch = m,
            Err(VerifyError::Bad(m)) => return Err(ListError::Refused(m)),
        }
    }
    Err(ListError::NoUpdate(mismatch))
}

async fn fetch_pair(base: &str, channel: &str, target: &str) -> Result<(Vec<u8>, Vec<u8>), String> {
    let (list, signature) = lastdb_cloud_api::node_release::list_object_paths(channel, target);
    let shown = format!("node list {channel}/{target}");
    if let Some(root) = base.strip_prefix("file://") {
        return read_local_pair(root, &list, &signature, &shown);
    }
    let client = crate::app_registry_index::registry_http_client()?;
    let url = format!("{base}/{list}");
    let bytes = crate::app_registry_index::fetch_url_capped(client, &url, &shown, MAX_OBJECT_BYTES)
        .await
        .map_err(|e| {
            e.replacen(
                crate::app_registry_index::ABSENT,
                "the release list is absent",
                1,
            )
        })?;
    let sig = crate::app_registry_index::fetch_url_capped(
        client,
        &format!("{base}/{signature}"),
        &format!("{shown} signature"),
        MAX_OBJECT_BYTES,
    )
    .await?;
    Ok((bytes, sig))
}

fn read_local_pair(
    root: &str,
    list: &str,
    signature: &str,
    shown: &str,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let root = std::path::Path::new(root);
    let read = |name: &str, label: &str| {
        let path = root.join(name);
        let bytes = fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                format!("the release list is absent: {label} is missing")
            } else {
                format!("cannot read {label}: {e}")
            }
        })?;
        if bytes.len() as u64 > MAX_OBJECT_BYTES {
            return Err(format!("{label} is larger than 1 MiB"));
        }
        Ok(bytes)
    };
    Ok((
        read(list, shown)?,
        read(signature, &format!("{shown} signature"))?,
    ))
}
