//! Canonical LastDB home directory filenames, Unix permission modes, retired paths,
//! and the single canonical snapshot file whitelist.

use crate::binary::{CURRENT_FILE, RUNS_DIR, RUN_HOME_MARKER, RUN_SUFFIX};

// --- Unix permission modes ---

/// Directory mode for LastDB home, database data, and private subdirectories (`0o700`).
pub const DIR_MODE: u32 = 0o700;
/// File mode for private keys, markers, locks, metadata, and run files (`0o600`).
pub const PRIVATE_FILE_MODE: u32 = 0o600;

// --- Home root files & directories (`<home>/...`) ---

/// 32-byte raw Ed25519 node identity seed (`0o600`).
pub const IDENTITY_KEY_FILE: &str = "identity.key";
/// Exclusive daemon home flock file (`0o600`).
pub const HOME_LOCK_FILE: &str = "lastdbd.lock";
/// macOS Spotlight opt-out marker (`0o600`).
pub const METADATA_NEVER_INDEX_FILE: &str = ".metadata_never_index";
/// Clean-shutdown durability receipt JSON (`0o600`).
pub const SHUTDOWN_FLUSH_READY_FILE: &str = ".shutdown_flush_ready";
/// Last fatal startup error message (`0o600`).
pub const LAST_BOOT_ERROR_FILE: &str = "last_boot_error.txt";
/// Cloud credentials JSON (`0o600`).
pub const CLOUD_CREDENTIALS_FILE: &str = "cloud-credentials.json";
/// Developer API key file (`0o600`).
pub const DEVELOPER_API_KEY_FILE: &str = "developer-api-key";
/// Installed-app grants catalog JSON (`0o600`).
pub const APP_GRANTS_FILE: &str = "app-grants.json";
/// Telemetry opt-in marker file.
pub const TELEMETRY_OPT_IN_FILE: &str = "telemetry-opt-in";

/// Directory holding `registry.json` and per-database `<id>/` folders.
pub const DATABASES_DIR: &str = "databases";
/// Owned/received database registry file inside [`DATABASES_DIR`].
pub const REGISTRY_FILE: &str = "registry.json";
/// Per-database data directory (`<home>/databases/<id>/data`).
pub const DATABASE_DATA_DIR: &str = "data";
/// Per-database restore staging directory (`<home>/databases/<id>/data.restore`).
pub const DATABASE_RESTORE_DIR: &str = "data.restore";
/// Marker file inside `data.restore` while swapping pieces into place.
pub const RESTORE_MOVING_FILE: &str = "moving";

/// Background log-sync state directory (`<home>/log-sync`).
pub const LOG_SYNC_DIR: &str = "log-sync";
/// Device ID file inside `log-sync/`.
pub const DEVICE_ID_FILE: &str = "device-id";
/// Wake trigger file inside `log-sync/`.
pub const LOG_SYNC_WAKE_FILE: &str = "wake";
/// Per-database birth proof file (`<home>/log-sync/<id>/birth.json`).
pub const LOG_SYNC_BIRTH_FILE: &str = "birth.json";
/// Per-database cached cloud usage file (`<home>/log-sync/<id>/cloud-usage.json`).
pub const LOG_SYNC_CLOUD_USAGE_FILE: &str = "cloud-usage.json";
/// Per-database incoming staging folder (`<home>/log-sync/<id>/incoming`).
pub const LOG_SYNC_INCOMING_DIR: &str = "incoming";
/// Per-database last published snapshot metadata (`<home>/log-sync/<id>/snapshot-last.json`).
pub const LOG_SYNC_SNAPSHOT_LAST_FILE: &str = "snapshot-last.json";
/// Per-database last observed snapshot summary (`<home>/log-sync/<id>/snapshot-known.json`).
pub const LOG_SYNC_SNAPSHOT_KNOWN_FILE: &str = "snapshot-known.json";
/// Per-database snapshot request/result/error/unverified sidecars.
pub const LOG_SYNC_SNAPSHOT_REQUEST_FILE: &str = "snapshot-request";
pub const LOG_SYNC_SNAPSHOT_RESULT_FILE: &str = "snapshot-result";
pub const LOG_SYNC_SNAPSHOT_ERROR_FILE: &str = "snapshot-error";
pub const LOG_SYNC_SNAPSHOT_UNVERIFIED_FILE: &str = "snapshot-unverified";
/// Per-database reclaim due/last/named/request/result/error sidecars.
pub const LOG_SYNC_RECLAIM_DUE_FILE: &str = "reclaim-due.json";
pub const LOG_SYNC_RECLAIM_LAST_FILE: &str = "reclaim-last.json";
pub const LOG_SYNC_RECLAIM_NAMED_FILE: &str = "reclaim-named.json";
pub const LOG_SYNC_RECLAIM_REQUEST_FILE: &str = "reclaim-request";
pub const LOG_SYNC_RECLAIM_RESULT_FILE: &str = "reclaim-result";
pub const LOG_SYNC_RECLAIM_ERROR_FILE: &str = "reclaim-error";
/// Per-database catch-up recovery mark and retained own-stream folder.
pub const LOG_SYNC_RESTORE_PENDING_FILE: &str = "restore-pending";
pub const LOG_SYNC_RESTORE_OWN_DIR: &str = "restore-own";

/// Ops history directory (`<home>/ops-history`).
pub const OPS_HISTORY_DIR: &str = "ops-history";
/// Daemon logs directory (`<home>/logs`).
pub const LOGS_DIR: &str = "logs";
/// Staged self-upgrade program binaries directory (`<home>/programs`).
pub const PROGRAMS_DIR: &str = "programs";
/// Upgrade state directory (`<home>/upgrade`).
pub const UPGRADE_DIR: &str = "upgrade";
/// Upgrade policy TOML file (`<home>/upgrade/config.toml`).
pub const UPGRADE_CONFIG_FILE: &str = "config.toml";
/// Upgrade history JSONL file (`<home>/upgrade/history.jsonl`).
pub const UPGRADE_HISTORY_FILE: &str = "history.jsonl";
/// Exclusive upgrade lock file (`<home>/upgrade/lock`).
pub const UPGRADE_LOCK_FILE: &str = "lock";
/// Stable install identifier for staged rollout buckets (`<home>/upgrade/install-id`).
pub const UPGRADE_INSTALL_ID_FILE: &str = "install-id";
/// Rejected candidate versions list (`<home>/upgrade/rejected`).
pub const UPGRADE_REJECTED_FILE: &str = "rejected";
/// Deferred service setup marker (`<home>/upgrade/setup-pending`).
pub const UPGRADE_SETUP_PENDING_FILE: &str = "setup-pending";
/// Anti-rollback signed release list cache directory (`<home>/upgrade/list-cache`).
pub const UPGRADE_LIST_CACHE_DIR: &str = "list-cache";
/// Managed-apps private list prefix catalog (`<apps_root>/private-lists.json`).
pub const PRIVATE_LISTS_FILE: &str = "private-lists.json";

// --- Per-database `data/` entries (`<home>/databases/<id>/data/...`) ---

/// Format-16 node marker file (`RECORD_NODE_BYTES`).
pub const NODE_MARKER: &str = "laststore-pack-node-v1";
/// Temp file used when staging `NODE_MARKER`.
pub const STAGED_NODE_MARKER: &str = ".laststore-pack-node-v1.tmp";
/// Initialization guard file present while creating a fresh store.
pub const CREATION_INTENT: &str = "laststore-run-initializing";
/// Primary KV run-home directory.
pub const RUN_DIR: &str = "disk-run";
/// Record file CAS run-home directory.
pub const CAS_DIR: &str = "disk-cas";
/// Device-local derived directory (excluded from snapshots).
pub const LOCAL_DIR: &str = "local";
/// Encrypted local-file-reference catalog (`0o600`, excluded from snapshots).
pub const LOCAL_FILE_REFS_FILE: &str = "local-file-refs.enc";
/// Legacy plaintext local-file-reference catalog migrated/deleted on open.
pub const LEGACY_LOCAL_FILE_REFS_FILE: &str = "local-file-refs.json";
/// Per-run-home exclusive flock file (`disk-run/LOCK`, `disk-cas/LOCK`).
pub const LOCK_FILE: &str = "LOCK";
/// Spooled accepted-file sidecar directory (`disk-run/accepted-files`).
pub const ACCEPTED_FILES_DIR: &str = "accepted-files";

/// Initial-snapshot prearm markers beside `<id>/data`.
pub const PREARM_READY_FILE: &str = ".signed-initial-snapshot";
pub const PREARM_STAGING_FILE: &str = ".signed-initial-snapshot-staging";
pub const PREARM_SOURCE_FRONTIER_FILE: &str = "source-frontier";

/// Retired paths refused on open/preflight.
pub const RETIRED_SHARED_DIR: &str = "disk-private";
pub const RETIRED_ACCEPTED_DIR: &str = "accepted-v1";
pub const RETIRED_RECEIVED_DATABASES_DIR: &str = "received-databases";

// --- Single canonical snapshot file whitelist ---

/// Top-level pieces swapped atomically on snapshot restore.
pub const SNAPSHOT_PIECES: [&str; 3] = [NODE_MARKER, RUN_DIR, CAS_DIR];

/// Run-home roots whose `laststore-run-home-v2`, `CURRENT`, and `runs/<uuid>.ldrun`
/// files travel in a snapshot.
pub const SNAPSHOT_RUN_ROOTS: [&str; 2] = [RUN_DIR, CAS_DIR];

/// The 5 mandatory fixed relative paths in every valid snapshot manifest.
pub const SNAPSHOT_REQUIRED_FILES: [&str; 5] = [
    "laststore-pack-node-v1",
    "disk-run/laststore-run-home-v2",
    "disk-run/CURRENT",
    "disk-cas/laststore-run-home-v2",
    "disk-cas/CURRENT",
];

/// Relative paths inside `<id>/data/` that are explicitly excluded from snapshots.
pub const SNAPSHOT_EXCLUDED_PATHS: &[&str] = &[
    "disk-run/LOCK",
    "disk-cas/LOCK",
    "disk-run/commit-log/",
    "disk-run/accepted-files/",
    "disk-run/CAS_DELETE",
    "disk-run/NODE_CLEANUP",
    "local-file-refs.enc",
    "local/",
];

/// Return `true` iff `s` is a canonical lowercase hyphenated UUID (`8-4-4-4-12`).
#[must_use]
pub fn is_canonical_lowercase_uuid(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, &b) in bytes.iter().enumerate() {
        let ok = if matches!(idx, 8 | 13 | 18 | 23) {
            b == b'-'
        } else {
            matches!(b, b'0'..=b'9' | b'a'..=b'f')
        };
        if !ok {
            return false;
        }
    }
    true
}

/// Return `true` iff `path` (relative to `<id>/data/`) is permitted inside a snapshot manifest:
/// the node marker, either store's `CURRENT` / `laststore-run-home-v2`, or
/// `(disk-run|disk-cas)/runs/<canonical-lowercase-uuid>.ldrun`.
#[must_use]
pub fn is_snapshot_native_path(path: &str) -> bool {
    if path == NODE_MARKER {
        return true;
    }
    let Some((root, name)) = path.split_once('/') else {
        return false;
    };
    if root != RUN_DIR && root != CAS_DIR {
        return false;
    }
    if name == CURRENT_FILE || name == RUN_HOME_MARKER {
        return true;
    }
    let Some(rest) = name
        .strip_prefix(RUNS_DIR)
        .and_then(|s| s.strip_prefix('/'))
    else {
        return false;
    };
    rest.strip_suffix(RUN_SUFFIX)
        .is_some_and(is_canonical_lowercase_uuid)
}
