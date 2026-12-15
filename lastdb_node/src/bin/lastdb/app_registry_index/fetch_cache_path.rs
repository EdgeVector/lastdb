//! Registry list cache paths, file locking, atomic writes, and Seatbelt read-only fallback policy.

use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use app_identity_crypto::VerifyingKey;
use disk_format::dto_home::StoredRegistryListFile as StoredList;
use lastdb_node::profile::endpoints::{
    registry_index_url_for, registry_list_keys_for, Environment,
};

use super::{str_err, IndexLocation, LoadedInterfaceList};

static MUTATING_CATALOG_DEPTH: AtomicUsize = AtomicUsize::new(0);

pub(crate) struct MutatingCatalogGuard(());

impl Drop for MutatingCatalogGuard {
    fn drop(&mut self) {
        MUTATING_CATALOG_DEPTH.fetch_sub(1, Ordering::Release);
    }
}

pub(crate) fn enter_mutating_catalog() -> MutatingCatalogGuard {
    MUTATING_CATALOG_DEPTH.fetch_add(1, Ordering::AcqRel);
    MutatingCatalogGuard(())
}

fn is_mutating_catalog_op() -> bool {
    MUTATING_CATALOG_DEPTH.load(Ordering::Acquire) > 0
}

pub(super) struct OpenedCache {
    pub(super) parent: PathBuf,
    pub(super) path: PathBuf,
    _lock: File,
    pub(super) cached: Option<(String, LoadedInterfaceList)>,
}

enum CacheError {
    Io(std::io::Error),
    Verify(String),
}

fn cache_file(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &[VerifyingKey],
) -> Result<PathBuf, String> {
    let sandbox_state = crate::app_sandbox::caller_is_sandboxed()
        .then(|| std::env::var_os("LASTDB_APP_DATA"))
        .flatten()
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute() && dir.is_dir())
        .map(|dir| dir.join("state"));
    let state = sandbox_state
        .or_else(|| {
            std::env::var_os("XDG_STATE_HOME")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")));
    let mut root = state
        .ok_or("HOME or XDG_STATE_HOME is required for the registry cache")?
        .join(disk_format::layout::APP_REGISTRY_CACHE_DIR)
        // The list grammar names the cache, as it names the tree: a list of another grammar is
        // a different list, not an older witness of this one.
        .join(format!(
            "lists-v{}",
            lastdb_cloud_api::registry::LIST_GRAMMAR
        ));
    let prod_index = registry_index_url_for(Environment::Prod).trim_end_matches('/');
    let trust_id = trust
        .iter()
        .map(app_identity_crypto::key_id)
        .collect::<Vec<_>>()
        .join("+");
    let prod_id = registry_list_keys_for(Environment::Prod)
        .iter()
        .map(|raw| {
            app_identity_crypto::verifying_key_from_base64(raw)
                .map(|key| app_identity_crypto::key_id(&key))
                .unwrap_or_default()
        })
        .collect::<Vec<_>>()
        .join("+");
    let pinned_prod = matches!(location, IndexLocation::Url { base, .. } if base == prod_index)
        && trust_id == prod_id;
    if !pinned_prod {
        let key = fold_db::hex::sha256_hex(
            format!("{trust_id}\0{}", location.cache_name(channel, api)).as_bytes(),
        );
        root = root.join("sources").join(key);
    }
    Ok(root
        .join(channel)
        .join("api")
        .join(format!("{api}.releases.json")))
}

fn read_cached_list(
    path: &Path,
    trust: &[VerifyingKey],
    channel: &str,
    api: u32,
) -> Result<Option<(String, LoadedInterfaceList)>, CacheError> {
    let raw = match fs::read(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(CacheError::Io(err)),
    };
    let v: StoredList = serde_json::from_slice(&raw)
        .map_err(|e| CacheError::Verify(format!("invalid registry cache: {e}")))?;
    if v.payload_sha256 != fold_db::hex::sha256_hex(&v.bytes) {
        return Err(CacheError::Verify("registry cache digest mismatch".into()));
    }
    let loaded = app_identity_crypto::load_interface_list_detailed(
        &v.bytes,
        &v.signature,
        trust,
        channel,
        api,
    )
    .map_err(CacheError::Verify)?;
    Ok(Some((v.payload_sha256, loaded)))
}

pub(super) fn write_cached_list(
    path: &Path,
    parent: &Path,
    val: &StoredList,
) -> Result<(), String> {
    use std::io::Write as _;
    let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
    let encoded = serde_json::to_vec(val).map_err(str_err)?;
    let mut opts = OpenOptions::new();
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
    fs::rename(&tmp, path).map_err(str_err)?;
    File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(str_err)
}

pub(super) fn open_cache(
    location: &IndexLocation,
    channel: &str,
    api: u32,
    trust: &[VerifyingKey],
    fresh: bool,
) -> Result<Option<OpenedCache>, String> {
    let allow_stateless =
        !fresh && !is_mutating_catalog_op() && crate::app_sandbox::caller_is_sandboxed();
    let path = match cache_file(location, channel, api, trust) {
        Ok(path) => path,
        Err(_) if allow_stateless => return Ok(None),
        Err(err) => return Err(err),
    };
    let parent = path
        .parent()
        .ok_or("registry cache parent missing")?
        .to_path_buf();
    let opened = (|| -> Result<OpenedCache, CacheError> {
        fs::create_dir_all(&parent).map_err(CacheError::Io)?;
        let mut opts = OpenOptions::new();
        opts.create(true).truncate(false).read(true).write(true);
        let lock = opts
            .open(parent.join(format!("{api}.lock")))
            .map_err(CacheError::Io)?;
        lock.lock().map_err(CacheError::Io)?;
        let cached = read_cached_list(&path, trust, channel, api)?;
        Ok(OpenedCache {
            parent,
            path,
            _lock: lock,
            cached,
        })
    })();
    match opened {
        Ok(cache) => Ok(Some(cache)),
        Err(CacheError::Io(_)) if allow_stateless => Ok(None),
        Err(CacheError::Io(err)) => Err(str_err(err)),
        Err(CacheError::Verify(err)) => Err(err),
    }
}
