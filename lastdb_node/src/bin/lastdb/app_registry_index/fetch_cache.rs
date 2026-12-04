//! Rollback-safe signed registry list caching and supported app API range merge.

use std::path::PathBuf;

use app_identity_crypto::VerifyingKey;
use disk_format::dto_home::StoredRegistryListFile as StoredList;

use super::{
    str_err, validate_channel, IndexLocation, InterfaceList, ABSENT, NO_LIST_PREFIX,
    PROD_INDEX_BASE_URL,
};

fn cache_file(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    releases: bool,
) -> Result<PathBuf, String> {
    let state = std::env::var_os("XDG_STATE_HOME").map(PathBuf::from);
    let state =
        state.or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")));
    let mut root = state
        .ok_or("HOME or XDG_STATE_HOME is required for the registry cache")?
        .join(disk_format::layout::APP_REGISTRY_CACHE_DIR);
    if !matches!(location, IndexLocation::Url { base, .. } if base == PROD_INDEX_BASE_URL) {
        let key = fold_db::hex::sha256_hex(location.fetch_address(channel, api).as_bytes());
        root = root.join("sources").join(key);
    }
    let name = if releases {
        format!("{api}.releases.json")
    } else {
        format!("{api}.json")
    };
    Ok(root.join(channel).join("api").join(name))
}

enum Download {
    Verified(Box<(StoredList, InterfaceList)>),
    Transport(String),
    Rejected(String),
}

fn check_list_constraints(location: &IndexLocation, list: &InterfaceList) -> Result<(), String> {
    let expected = if let IndexLocation::Url { base, .. } = location {
        lastdb_node::profile::endpoints::environment_for_registry_index_url(base)
    } else {
        None
    };
    if let Some(expected) = expected.filter(|env| {
        list.environment
            .as_deref()
            .is_some_and(|listed| listed != env.as_str())
    }) {
        return Err(format!(
            "registry list is bound to another environment, not {}",
            expected.as_str()
        ));
    }
    let Some(expires_at) = list.expires_at.as_deref() else {
        return Ok(());
    };
    let exp = chrono::DateTime::parse_from_rfc3339(expires_at)
        .map_err(|_| "registry list has invalid expires_at".to_owned())?;
    if chrono::DateTime::parse_from_rfc3339(&list.generated_at)
        .is_ok_and(|generated| exp <= generated)
    {
        return Err("registry list expires_at is not after generated_at".into());
    }
    if chrono::Utc::now() > exp.with_timezone(&chrono::Utc) {
        return Err(format!("registry list expired at {expires_at}"));
    }
    Ok(())
}

fn read_cached_list(
    path: &std::path::Path,
    trust: &VerifyingKey,
    channel: &str,
    api: u32,
) -> Result<Option<(String, InterfaceList)>, String> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read(path).map_err(str_err)?;
    let v: StoredList =
        serde_json::from_slice(&raw).map_err(|e| format!("invalid registry cache: {e}"))?;
    if v.payload_sha256 != fold_db::hex::sha256_hex(&v.bytes) {
        return Err("registry cache digest mismatch".into());
    }
    let list =
        app_identity_crypto::load_interface_list(&v.bytes, &v.signature, trust, channel, api)?;
    Ok(Some((v.payload_sha256, list)))
}

fn write_cached_list(
    path: &std::path::Path,
    parent: &std::path::Path,
    val: &StoredList,
) -> Result<(), String> {
    use std::io::Write as _;
    let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
    let encoded = serde_json::to_vec(val).map_err(str_err)?;
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(disk_format::layout::PRIVATE_FILE_MODE);
    }
    let mut file = opts.open(&tmp).map_err(str_err)?;
    file.write_all(&encoded).map_err(str_err)?;
    file.sync_all().map_err(str_err)?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(str_err)?;
    std::fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(str_err)
}

async fn fetch_list(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &VerifyingKey,
    releases: bool,
    fresh: bool,
) -> Result<InterfaceList, String> {
    validate_channel(channel)?;
    let fetched = if releases {
        location.fetch_releases(channel, api).await
    } else {
        location.fetch_interface(channel, api).await
    };
    let download = match fetched {
        Ok((bytes, signature)) => {
            match app_identity_crypto::load_interface_list(&bytes, &signature, trust, channel, api)
                .and_then(|list| {
                    check_list_constraints(location, &list)?;
                    if releases != (list.list_version == 2) {
                        return Err(
                            "registry catalogue grammar does not match the requested path".into(),
                        );
                    }
                    Ok(list)
                }) {
                Ok(list) => {
                    let payload_sha256 = fold_db::hex::sha256_hex(&bytes);
                    Download::Verified(Box::new((
                        StoredList {
                            payload_sha256,
                            bytes,
                            signature,
                        },
                        list,
                    )))
                }
                Err(err) => Download::Rejected(err),
            }
        }
        Err(err) => Download::Transport(err),
    };
    let path = cache_file(location, channel, api, releases)?;
    let parent = path.parent().ok_or("registry cache parent missing")?;
    std::fs::create_dir_all(parent).map_err(str_err)?;
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).truncate(false).read(true).write(true);
    let lock = opts.open(path.with_extension("lock")).map_err(str_err)?;
    lock.lock().map_err(str_err)?;
    let cached = read_cached_list(&path, trust, channel, api)?;
    match download {
        Download::Verified(boxed) => {
            let (val, list) = *boxed;
            if let Some((sha, old)) = cached {
                if list.seq < old.seq {
                    return Err(format!(
                        "registry list rollback rejected: seq {} is below verified seq {}",
                        list.seq, old.seq
                    ));
                }
                if list.seq == old.seq {
                    if val.payload_sha256 != sha {
                        return Err(format!(
                            "registry list equivocation rejected: two different lists carry seq {}",
                            list.seq
                        ));
                    }
                    return Ok(old);
                }
            }
            write_cached_list(&path, parent, &val)?;
            Ok(list)
        }
        Download::Rejected(err) => Err(format!("registry list verification failed: {err}")),
        Download::Transport(err) => {
            // Historical releases are selectable only from a fresh signed eligibility view.
            // The cache is an anti-rollback witness, never authority to resurrect a withdrawal.
            if releases || fresh {
                return Err(if cached.is_some() {
                    format!(
                        "current signed catalogue is required; refusing cached eligibility: {err}"
                    )
                } else {
                    err
                });
            }
            let Some((_, old)) = cached else {
                return Err(err);
            };
            check_list_constraints(location, &old)?;
            eprintln!(
                "note: registry unreachable; using verified cached seq {}: {err}",
                old.seq
            );
            Ok(old)
        }
    }
}

/// The apps a node can install on one channel: for each app, its entry from the
/// highest list between the node's minimum supported app API version and its own.
pub async fn fetch_supported(
    location: &IndexLocation,
    channel: &str,
    (min_api, api): (u32, u32),
    trust: &VerifyingKey,
) -> Result<InterfaceList, String> {
    fetch_supported_with_freshness(location, channel, (min_api, api), trust, false).await
}

/// Verify current eligibility without using an offline cache as authority.
/// Cached signatures and sequences remain anti-rollback/equivocation witnesses.
pub async fn fetch_supported_fresh(
    location: &IndexLocation,
    channel: &str,
    range: (u32, u32),
    trust: &VerifyingKey,
) -> Result<InterfaceList, String> {
    fetch_supported_with_freshness(location, channel, range, trust, true).await
}

async fn fetch_supported_with_freshness(
    location: &IndexLocation,
    channel: &str,
    (min_api, api): (u32, u32),
    trust: &VerifyingKey,
    fresh: bool,
) -> Result<InterfaceList, String> {
    let mut merged: Option<InterfaceList> = None;
    let mut newest: Option<String> = None;
    for level in (min_api.min(api)..=api).rev() {
        let fetched = match fetch_list(location, channel, level, trust, true, fresh).await {
            Err(e) if e.starts_with(ABSENT) => {
                fetch_list(location, channel, level, trust, false, fresh).await
            }
            result => result,
        };
        let list = match fetched {
            Ok(list) => list,
            Err(e) if e.starts_with(ABSENT) => continue,
            Err(e) => return Err(e),
        };
        newest = newer_generated_at(newest, &list.generated_at);
        if let Some(top) = merged.as_mut() {
            for entry in list.apps {
                if !top.apps.iter().any(|e| e.app_id == entry.app_id) {
                    top.apps.push(entry);
                }
            }
            for entry in list.releases {
                if !top
                    .releases
                    .iter()
                    .any(|old| old.app_id == entry.app_id && old.app_version == entry.app_version)
                {
                    top.releases.push(entry);
                }
            }
            top.list_version = top.list_version.max(list.list_version);
        } else {
            merged = Some(list);
        }
    }
    if let Some(generated_at) = newest.as_deref() {
        note_stale_list(generated_at);
    }
    merged.ok_or_else(|| {
        format!("{NO_LIST_PREFIX}{channel} list for lastdb app API {min_api} to {api}")
    })
}

fn newer_generated_at(current: Option<String>, candidate: &str) -> Option<String> {
    let Ok(at) = chrono::DateTime::parse_from_rfc3339(candidate) else {
        return current;
    };
    let keep = current
        .as_deref()
        .is_some_and(|prev| chrono::DateTime::parse_from_rfc3339(prev).is_ok_and(|old| old >= at));
    if keep {
        current
    } else {
        Some(candidate.to_owned())
    }
}

fn note_stale_list(generated_at: &str) {
    let stale = chrono::DateTime::parse_from_rfc3339(generated_at)
        .is_ok_and(|stamp| chrono::Utc::now().signed_duration_since(stamp).num_days() >= 7);
    if stale {
        eprintln!("note: registry list was generated at {generated_at} (at least 7 days ago)");
    }
}
