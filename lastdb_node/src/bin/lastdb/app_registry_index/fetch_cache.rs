//! Rollback-safe signed registry list caching and supported app API range merge.

use std::path::PathBuf;

use app_identity_crypto::VerifyingKey;
use disk_format::dto_home::StoredRegistryListFile as StoredList;

use super::{
    str_err, validate_channel, IndexLocation, InterfaceList, LoadedInterfaceList, ABSENT,
    NO_LIST_PREFIX,
};

fn cache_file(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &VerifyingKey,
    releases: bool,
) -> Result<PathBuf, String> {
    let state = std::env::var_os("XDG_STATE_HOME").map(PathBuf::from);
    let state =
        state.or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")));
    let mut root = state
        .ok_or("HOME or XDG_STATE_HOME is required for the registry cache")?
        .join(disk_format::layout::APP_REGISTRY_CACHE_DIR);
    let prod_index = lastdb_node::profile::endpoints::registry_index_url_for(
        lastdb_node::profile::endpoints::Environment::Prod,
    )
    .trim_end_matches('/');
    let trust_id = app_identity_crypto::key_id(trust);
    let pinned_prod = matches!(location, IndexLocation::Url { base, .. } if base == prod_index)
        && app_identity_crypto::verifying_key_from_base64(
            lastdb_node::profile::endpoints::registry_list_key_for(
                lastdb_node::profile::endpoints::Environment::Prod,
            ),
        )
        .is_ok_and(|pinned| app_identity_crypto::key_id(&pinned) == trust_id);
    if !pinned_prod {
        let key = fold_db::hex::sha256_hex(
            format!("{trust_id}\0{}", location.fetch_address(channel, api)).as_bytes(),
        );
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
    Verified(Box<(StoredList, LoadedInterfaceList)>),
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
) -> Result<Option<(String, LoadedInterfaceList)>, String> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read(path).map_err(str_err)?;
    let v: StoredList =
        serde_json::from_slice(&raw).map_err(|e| format!("invalid registry cache: {e}"))?;
    if v.payload_sha256 != fold_db::hex::sha256_hex(&v.bytes) {
        return Err("registry cache digest mismatch".into());
    }
    let loaded = app_identity_crypto::load_interface_list_detailed(
        &v.bytes,
        &v.signature,
        trust,
        channel,
        api,
    )?;
    Ok(Some((v.payload_sha256, loaded)))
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

fn verify_downloaded_list(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &VerifyingKey,
    releases: bool,
    fetched: Result<(Vec<u8>, Vec<u8>), String>,
) -> Download {
    match fetched {
        Ok((bytes, signature)) => {
            match app_identity_crypto::load_interface_list_detailed(
                &bytes, &signature, trust, channel, api,
            )
            .and_then(|loaded| {
                check_list_constraints(location, &loaded.list)?;
                if releases != (loaded.list.list_version == 2) {
                    return Err(
                        "registry catalogue grammar does not match the requested path".into(),
                    );
                }
                Ok(loaded)
            }) {
                Ok(loaded) => {
                    let payload_sha256 = fold_db::hex::sha256_hex(&bytes);
                    Download::Verified(Box::new((
                        StoredList {
                            payload_sha256,
                            bytes,
                            signature,
                        },
                        loaded,
                    )))
                }
                Err(err) => Download::Rejected(err),
            }
        }
        Err(err) => Download::Transport(err),
    }
}

async fn fetch_list(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &VerifyingKey,
    releases: bool,
    fresh: bool,
) -> Result<LoadedInterfaceList, String> {
    validate_channel(channel)?;
    let fetched = if releases {
        location.fetch_releases(channel, api).await
    } else {
        location.fetch_interface(channel, api).await
    };
    let download = verify_downloaded_list(location, channel, api, trust, releases, fetched);
    let path = cache_file(location, channel, api, trust, releases)?;
    let parent = path.parent().ok_or("registry cache parent missing")?;
    std::fs::create_dir_all(parent).map_err(str_err)?;
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).truncate(false).read(true).write(true);
    let lock = opts
        .open(parent.join(format!("{api}.lock")))
        .map_err(str_err)?;
    lock.lock().map_err(str_err)?;
    let cached = read_cached_list(&path, trust, channel, api)?;
    match download {
        Download::Verified(boxed) => {
            let (val, mut loaded) = *boxed;
            let mut prior_revs = Vec::new();
            if let Some((sha, mut old)) = cached {
                if loaded.list.seq < old.list.seq {
                    return Err(format!(
                        "registry list rollback rejected: seq {} is below verified seq {}",
                        loaded.list.seq, old.list.seq
                    ));
                }
                if loaded.list.seq == old.list.seq {
                    if val.payload_sha256 != sha {
                        return Err(format!(
                            "registry list equivocation rejected: two different lists carry seq {}",
                            loaded.list.seq
                        ));
                    }
                    super::retained_revocations::merge_and_persist(
                        parent,
                        channel,
                        api,
                        &[],
                        &mut old.list.revocations,
                    )?;
                    return Ok(old);
                }
                prior_revs = old.list.revocations;
            }
            super::retained_revocations::merge_and_persist(
                parent,
                channel,
                api,
                &prior_revs,
                &mut loaded.list.revocations,
            )?;
            write_cached_list(&path, parent, &val)?;
            Ok(loaded)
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
            let Some((_, mut old)) = cached else {
                return Err(err);
            };
            check_list_constraints(location, &old.list)?;
            super::retained_revocations::merge_into_cached(
                parent,
                channel,
                api,
                &mut old.list.revocations,
            )?;
            eprintln!(
                "note: registry unreachable; using verified cached seq {}: {err}",
                old.list.seq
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
) -> Result<LoadedInterfaceList, String> {
    fetch_supported_with_freshness(location, channel, (min_api, api), trust, false).await
}

/// Verify current eligibility without using an offline cache as authority.
/// Cached signatures and sequences remain anti-rollback/equivocation witnesses.
pub async fn fetch_supported_fresh(
    location: &IndexLocation,
    channel: &str,
    range: (u32, u32),
    trust: &VerifyingKey,
) -> Result<LoadedInterfaceList, String> {
    fetch_supported_with_freshness(location, channel, range, trust, true).await
}

async fn fetch_supported_with_freshness(
    location: &IndexLocation,
    channel: &str,
    (min_api, api): (u32, u32),
    trust: &VerifyingKey,
    fresh: bool,
) -> Result<LoadedInterfaceList, String> {
    let mut merged: Option<LoadedInterfaceList> = None;
    let mut newest: Option<String> = None;
    for level in (min_api.min(api)..=api).rev() {
        let fetched = match fetch_list(location, channel, level, trust, true, fresh).await {
            Err(e) if e.starts_with(ABSENT) => {
                fetch_list(location, channel, level, trust, false, fresh).await
            }
            result => result,
        };
        let loaded = match fetched {
            Ok(loaded) => loaded,
            Err(e) if e.starts_with(ABSENT) => continue,
            Err(e) => return Err(e),
        };
        newest = super::retained_revocations::newer_generated_at(newest, &loaded.list.generated_at);
        if let Some(top) = merged.as_mut() {
            for entry in loaded.list.apps {
                let shadowed = top.list.apps.iter().any(|e| e.app_id == entry.app_id)
                    || top
                        .incompatible
                        .iter()
                        .any(|inc| inc.in_apps && inc.app_id == entry.app_id);
                if !shadowed {
                    top.list.apps.push(entry);
                }
            }
            for entry in loaded.list.releases {
                let shadowed =
                    top.list.releases.iter().any(|old| {
                        old.app_id == entry.app_id && old.app_version == entry.app_version
                    }) || top.incompatible.iter().any(|inc| {
                        inc.app_id == entry.app_id
                            && (inc.app_version.as_deref() == Some(entry.app_version.as_str())
                                || (inc.in_apps && inc.app_version.is_none()))
                    });
                if !shadowed {
                    top.list.releases.push(entry);
                }
            }
            for inc in loaded.incompatible {
                let shadowed = if inc.in_apps {
                    top.list.apps.iter().any(|e| e.app_id == inc.app_id)
                        || top
                            .incompatible
                            .iter()
                            .any(|old| old.in_apps && old.app_id == inc.app_id)
                } else {
                    top.list.releases.iter().any(|old| {
                        old.app_id == inc.app_id
                            && inc.app_version.as_deref() == Some(old.app_version.as_str())
                    }) || top
                        .incompatible
                        .iter()
                        .any(|old| old.app_id == inc.app_id && old.app_version == inc.app_version)
                };
                if !shadowed {
                    top.incompatible.push(inc);
                }
            }
            for (key, meta) in loaded.list.tarballs {
                top.list.tarballs.entry(key).or_insert(meta);
            }
            for rev in loaded.list.revocations {
                if !top.list.revocations.contains(&rev) {
                    top.list.revocations.push(rev);
                }
            }
            for rot in loaded.list.key_rotations {
                if !top.list.key_rotations.contains(&rot) {
                    top.list.key_rotations.push(rot);
                }
            }
            top.list.list_version = top.list.list_version.max(loaded.list.list_version);
        } else {
            merged = Some(loaded);
        }
    }
    if let Some(generated_at) = newest.as_deref() {
        super::retained_revocations::note_stale_list(generated_at);
    }
    merged.ok_or_else(|| {
        format!("{NO_LIST_PREFIX}{channel} list for lastdb app API {min_api} to {api}")
    })
}
