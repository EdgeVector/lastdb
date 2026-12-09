//! Rollback-safe signed registry list caching and supported app API range merge.

use std::path::Path;

use app_identity_crypto::VerifyingKey;
use disk_format::dto_home::StoredRegistryListFile as StoredList;
use lastdb_node::profile::endpoints::environment_for_registry_index_url;

use super::fetch_cache_path::{open_cache, write_cached_list};
use super::{
    retained_revocations as retained, validate_channel, IndexLocation, InterfaceList,
    LoadedInterfaceList, ABSENT, NO_LIST_PREFIX,
};

enum Download {
    Verified(Box<(StoredList, LoadedInterfaceList)>),
    Transport(String),
    Rejected(String),
}

fn check_list_constraints(location: &IndexLocation, list: &InterfaceList) -> Result<(), String> {
    let expected = if let IndexLocation::Url { base, .. } = location {
        environment_for_registry_index_url(base)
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

fn verify_downloaded_list(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &VerifyingKey,
    fetched: Result<(Vec<u8>, Vec<u8>), String>,
) -> Download {
    match fetched {
        Ok((bytes, signature)) => {
            match app_identity_crypto::load_interface_list_detailed(
                &bytes, &signature, trust, channel, api,
            )
            .and_then(|loaded| {
                check_list_constraints(location, &loaded.list)?;
                if loaded.list.list_version != 2 {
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

fn stateless_download(download: Download) -> Result<LoadedInterfaceList, String> {
    match download {
        Download::Verified(boxed) => Ok(boxed.1),
        Download::Rejected(err) => Err(format!("registry list verification failed: {err}")),
        Download::Transport(err) => Err(err),
    }
}

async fn fetch_list(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &VerifyingKey,
    fresh: bool,
) -> Result<LoadedInterfaceList, String> {
    validate_channel(channel)?;
    let fetched = location.fetch_releases(channel, api).await;
    let download = verify_downloaded_list(location, channel, api, trust, fetched);
    let Some(cache) = open_cache(location, channel, api, trust, fresh)? else {
        return stateless_download(download);
    };
    apply_download(
        location,
        (&cache.parent, &cache.path),
        (channel, api),
        fresh,
        download,
        cache.cached,
    )
}

fn persist_trust_links(
    parent: &Path,
    channel: &str,
    api: u32,
    prior_revs: &[app_identity_crypto::SignedAppRevocation],
    prior_rots: &[app_identity_crypto::SignedAppKeyRotation],
    list: &mut InterfaceList,
) -> Result<(), String> {
    retained::merge_and_persist(parent, channel, api, prior_revs, &mut list.revocations)?;
    retained::merge_and_persist_rotations(parent, api, prior_rots, &mut list.key_rotations)
}

fn apply_download(
    location: &IndexLocation,
    (parent, path): (&Path, &Path),
    (channel, api): (&str, u32),
    fresh: bool,
    download: Download,
    cached: Option<(String, LoadedInterfaceList)>,
) -> Result<LoadedInterfaceList, String> {
    match download {
        Download::Verified(boxed) => {
            let (val, mut loaded) = *boxed;
            let (mut prior_revs, mut prior_rots) = (Vec::new(), Vec::new());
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
                    persist_trust_links(parent, channel, api, &[], &[], &mut old.list)?;
                    return Ok(old);
                }
                prior_revs = old.list.revocations;
                prior_rots = old.list.key_rotations;
            }
            persist_trust_links(
                parent,
                channel,
                api,
                &prior_revs,
                &prior_rots,
                &mut loaded.list,
            )?;
            write_cached_list(path, parent, &val)?;
            Ok(loaded)
        }
        Download::Rejected(err) => Err(format!("registry list verification failed: {err}")),
        Download::Transport(err) => {
            // Historical releases are selectable only from a fresh signed eligibility view.
            // The cache is an anti-rollback witness, never authority to resurrect a withdrawal.
            if fresh {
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
            retained::merge_into_cached(parent, channel, api, &mut old.list.revocations)?;
            retained::merge_rotations_into_cached(parent, api, &mut old.list.key_rotations)?;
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
        let loaded = match fetch_list(location, channel, level, trust, fresh).await {
            Ok(loaded) => loaded,
            Err(e) if e.starts_with(ABSENT) => continue,
            Err(e) => return Err(e),
        };
        newest = retained::newer_generated_at(newest, &loaded.list.generated_at);
        if let Some(top) = merged.as_mut() {
            retained::merge_lower_api_level(top, loaded);
        } else {
            merged = Some(loaded);
        }
    }
    if let Some(generated_at) = newest.as_deref() {
        retained::note_stale_list(generated_at);
    }
    merged.ok_or_else(|| {
        format!("{NO_LIST_PREFIX}{channel} list for lastdb app API {min_api} to {api}")
    })
}
