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
/// Write-once Origin App attribution JSON (`0o600`).
pub const ORIGIN_APP_FILE: &str = "origin-app.json";
/// Installed-app grants catalog JSON (`0o600`).
pub const APP_GRANTS_FILE: &str = "app-grants.json";
/// Telemetry opt-in marker file (content `b"1\n"`).
pub const TELEMETRY_OPT_IN_FILE: &str = "telemetry-opt-in";
/// Recovery phrase file written by `lastdb backup setup` / enrollment (`0o600`).
pub const RECOVERY_PHRASE_FILE: &str = "recovery-phrase.txt";
/// Cloud enrollment device-ID intent file (`0o600`).
pub const NATIVE_BACKUP_DEVICE_ID_FILE: &str = ".native_backup_device_id";
/// Exclusive cloud enrollment lock file (`0o600`).
pub const NATIVE_BACKUP_LOCK_FILE: &str = ".native_backup_enrollment.lock";
/// Pending cloud credentials staging file during enrollment (`0o600`).
pub const NATIVE_BACKUP_PENDING_FILE: &str = ".native_backup_credentials.pending";
/// Credentials-recovery registration intent JSON (`0o600`).
pub const NATIVE_BACKUP_REGISTRATION_FILE: &str = ".native_backup_registration.json";

/// Directory holding `registry.json` and per-database `<id>/` folders.
pub const DATABASES_DIR: &str = "databases";
/// Owned/received database registry file inside [`DATABASES_DIR`].
pub const REGISTRY_FILE: &str = "registry.json";
/// Per-database data directory (`<home>/databases/<id>/data`).
pub const DATABASE_DATA_DIR: &str = "data";
/// Suffix appended to a database store directory for snapshot restore staging.
pub const DATABASE_RESTORE_SUFFIX: &str = ".restore";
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
/// Pairing one-time session file inside `log-sync/`.
pub const LOG_SYNC_PAIRING_SESSION_FILE: &str = "pairing-session";
/// Pairing pending derived-database store list inside `log-sync/`.
pub const LOG_SYNC_PAIRING_NEW_STORES_FILE: &str = "pairing-new-stores";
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
/// The nonce of a snapshot request that may first erase the relay copy (`database.reset`).
pub const LOG_SYNC_SNAPSHOT_ERASE_FILE: &str = "snapshot-erase";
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
/// Suffix for kept signed entries inside `restore-own/` (`<seq:020>.entry`).
pub const LOG_SYNC_RESTORE_OWN_ENTRY_SUFFIX: &str = ".entry";
/// Suffix for kept sealed files inside `restore-own/` (`<seq:020>.bin`).
pub const LOG_SYNC_RESTORE_OWN_FILE_SUFFIX: &str = ".bin";

/// Ops history directory (`<home>/ops-history`).
pub const OPS_HISTORY_DIR: &str = "ops-history";
/// Filename prefix for minute-bucket ops history logs (`ops-<unix_secs>.jsonl`).
pub const OPS_HISTORY_FILE_PREFIX: &str = "ops-";
/// Filename suffix for minute-bucket ops history logs.
pub const OPS_HISTORY_FILE_SUFFIX: &str = ".jsonl";
/// Daemon logs directory (`<home>/logs`).
pub const LOGS_DIR: &str = "logs";
/// Staged self-upgrade program binaries directory (`<home>/programs`).
pub const PROGRAMS_DIR: &str = "programs";
/// Signed release metadata JSON inside `<home>/programs/<version>/release.json`.
pub const UPGRADE_RELEASE_FILE: &str = "release.json";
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
/// Saved pre-adopt service job definition (`<home>/upgrade/job-definition.before-adopt`).
pub const UPGRADE_BEFORE_ADOPT_FILE: &str = "job-definition.before-adopt";
/// The handoff of the old build's drain to the new build's checks (`<home>/upgrade/handoff.json`).
pub const UPGRADE_HANDOFF_FILE: &str = "handoff.json";
/// Retired legacy preview mailbox invites directory (`<home>/mailbox-invites`); kept for disk-format manifest compatibility.
pub const MAILBOX_INVITES_DIR: &str = "mailbox-invites";
/// Retired legacy preview mailbox requests directory (`<home>/mailbox-requests`); kept for disk-format manifest compatibility.
pub const MAILBOX_REQUESTS_DIR: &str = "mailbox-requests";
/// Retired legacy preview mailbox joins directory (`<home>/mailbox-joins`); kept for disk-format manifest compatibility.
pub const MAILBOX_JOINS_DIR: &str = "mailbox-joins";
/// Opt-out marker (`<home>/mailbox-disabled`). A regular file turns mailbox off.
/// Missing means on. Not part of a snapshot.
pub const MAILBOX_DISABLED_FILE: &str = "mailbox-disabled";
/// Retired legacy preview grant sidecar suffix (`<address>.grant`); kept for disk-format manifest compatibility.
pub const MAILBOX_GRANT_SUFFIX: &str = ".grant";
/// Retired legacy preview join sidecar suffix (`<address>.join`); kept for disk-format manifest compatibility.
pub const MAILBOX_JOIN_SUFFIX: &str = ".join";
/// Retired legacy preview upload-URL sidecar suffix (`<address>.upload`); kept for disk-format manifest compatibility.
pub const MAILBOX_UPLOAD_SUFFIX: &str = ".upload";

// --- Managed apps root & registry cache entries (`<apps_root>/...`, `<state>/...`) ---

/// Managed-apps private list prefix catalog (`<apps_root>/private-lists.json`).
pub const PRIVATE_LISTS_FILE: &str = "private-lists.json";
/// Exclusive lock for `<apps_root>/private-lists.json`.
pub const PRIVATE_LISTS_LOCK_FILE: &str = "private-lists.lock";
/// Multi-app dependency transaction recovery journal (`<apps_root>/dependency-transaction.json`).
pub const DEPENDENCY_TRANSACTION_FILE: &str = "dependency-transaction.json";
/// Exclusive multi-app dependency transaction lock (`<apps_root>/dependency-install.lock`).
pub const DEPENDENCY_INSTALL_LOCK_FILE: &str = "dependency-install.lock";
/// Installed managed app receipt (`<apps_root>/<app_id>/versions/<sha>-<ts>/lastdb-app-install.json`).
pub const MANAGED_RECEIPT_FILE: &str = "lastdb-app-install.json";
/// Unpacked source tarball or local-checkout integrity manifest
/// (`<apps_root>/<app_id>/versions/<sha>-<ts>/.lastdb-tarball-manifest.json`).
pub const TARBALL_MANIFEST_FILE: &str = ".lastdb-tarball-manifest.json";
/// Per-app install lock (`<apps_root>/<app_id>/install.lock`).
pub const MANAGED_INSTALL_LOCK_FILE: &str = "install.lock";
/// Per-app rolled-back source SHA hold marker (`<apps_root>/<app_id>/rejected-source`).
pub const MANAGED_REJECTED_SOURCE_FILE: &str = "rejected-source";
/// Per-app last registry update check stamp (`<apps_root>/<app_id>/last-checked`).
pub const MANAGED_LAST_CHECKED_FILE: &str = "last-checked";
/// Per-app background poll and quiet step output log (`<apps_root>/<app_id>/last-steps.log`).
pub const MANAGED_STEP_LOG_FILE: &str = "last-steps.log";
/// Per-app retained versions directory (`<apps_root>/<app_id>/versions`).
pub const MANAGED_VERSIONS_DIR: &str = "versions";
/// Per-app private data directory (`<apps_root>/<app_id>/data`).
pub const MANAGED_DATA_DIR: &str = "data";
/// Signed registry list cache & poll-state directory (`$XDG_STATE_HOME/lastdb-app-registry`).
pub const APP_REGISTRY_CACHE_DIR: &str = "lastdb-app-registry";
/// Suffix for monotonically retained signed app revocations (`<api>.revocations.json`).
pub const APP_REGISTRY_REVOCATIONS_SUFFIX: &str = ".revocations.json";
/// Suffix for monotonically retained signed app key rotations (`<api>.rotations.json`).
pub const APP_REGISTRY_ROTATIONS_SUFFIX: &str = ".rotations.json";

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

/// Initial-snapshot prearm markers beside `<home>/databases/<id>/data`.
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

const fn bytes_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

const fn concat_eq(prefix: &[u8], sep: Option<u8>, suffix: &[u8], full: &[u8]) -> bool {
    let sep_len = if sep.is_some() { 1 } else { 0 };
    if full.len() != prefix.len() + sep_len + suffix.len() {
        return false;
    }
    let mut i = 0;
    while i < prefix.len() {
        if full[i] != prefix[i] {
            return false;
        }
        i += 1;
    }
    if let Some(byte) = sep {
        if full[i] != byte {
            return false;
        }
        i += 1;
    }
    let mut j = 0;
    while j < suffix.len() {
        if full[i + j] != suffix[j] {
            return false;
        }
        j += 1;
    }
    true
}

/// Compile-time consistency checks tying composite layout constants to their components.
const _: () = {
    assert!(concat_eq(
        DATABASE_DATA_DIR.as_bytes(),
        None,
        DATABASE_RESTORE_SUFFIX.as_bytes(),
        DATABASE_RESTORE_DIR.as_bytes(),
    ));
    assert!(bytes_eq(
        SNAPSHOT_REQUIRED_FILES[0].as_bytes(),
        NODE_MARKER.as_bytes(),
    ));
    assert!(concat_eq(
        RUN_DIR.as_bytes(),
        Some(b'/'),
        RUN_HOME_MARKER.as_bytes(),
        SNAPSHOT_REQUIRED_FILES[1].as_bytes(),
    ));
    assert!(concat_eq(
        RUN_DIR.as_bytes(),
        Some(b'/'),
        CURRENT_FILE.as_bytes(),
        SNAPSHOT_REQUIRED_FILES[2].as_bytes(),
    ));
    assert!(concat_eq(
        CAS_DIR.as_bytes(),
        Some(b'/'),
        RUN_HOME_MARKER.as_bytes(),
        SNAPSHOT_REQUIRED_FILES[3].as_bytes(),
    ));
    assert!(concat_eq(
        CAS_DIR.as_bytes(),
        Some(b'/'),
        CURRENT_FILE.as_bytes(),
        SNAPSHOT_REQUIRED_FILES[4].as_bytes(),
    ));
};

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
