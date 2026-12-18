//! Unix-socket headers, filenames, and App API limits. Route paths are the `PATH` of each
//! route marker in [`crate::route`].

/// HTTP header names used on the owner and app Unix sockets.
pub mod headers {
    /// Required on `apps.sock`: identifies the calling installed app.
    pub const X_LASTDB_APP: &str = "X-LastDB-App";
    /// Optional client label reported by `lastdb ops` on the owner socket.
    pub const X_LASTDB_CLIENT: &str = "X-LastDB-Client";
    /// Optional positive consumer PID (`> 1`) on `POST /app/v6/x/app_bind` and `POST /api/v2/apps/bind`
    /// so `lastdbd` retains the bound capability socket while the consumer process remains alive.
    pub const X_LASTDB_CONSUMER_PID: &str = "X-LastDB-Consumer-Pid";
    /// Optional retry/proposal key on `POST /app/v6/write`, `POST /app/v6/x/databases` (`create`),
    /// and `POST /api/v2/databases`.
    pub const IDEMPOTENCY_KEY: &str = "Idempotency-Key";
    /// Seconds to wait before retrying a retryable refusal (`503` or `400 key_filling`).
    pub const RETRY_AFTER: &str = "Retry-After";
    /// Optional on `POST /api/v2/apps/bind`: the launcher directory name to register for the app.
    pub const X_LASTDB_LAUNCHER_DIR: &str = "X-LastDB-Launcher-Dir";
    /// Optional on `POST /api/v2/apps/bind`: `1` registers the launcher directory without binding.
    pub const X_LASTDB_REGISTER_ONLY: &str = "X-LastDB-Register-Only";
}

/// Socket filenames created under a LastDB home directory.
pub mod sockets {
    /// Owner control and data Unix socket.
    pub const OWNER_SOCKET_FILE_NAME: &str = "owner.sock";
    /// Installed-app Unix socket serving only `/app/v6/*`.
    pub const APP_SOCKET_FILE_NAME: &str = "apps.sock";

    /// How a client finds the node's socket and the app id it acts as.
    ///
    /// An explicit path takes precedence. Otherwise use
    /// 1. `path_env` (`LASTDB_SOCKET_PATH`) when set and not empty. The launcher sets it to
    ///    the app's capability socket for a launched app.
    /// 2. `<home>/app_socket` for Rust and TypeScript `AppClient`, or `<home>/owner_socket`
    ///    for owner and legacy clients. Use nonempty `home_env` (`LASTDB_HOME`) for the home,
    ///    else `default_home` under the user's home directory (`HOME`).
    ///
    /// A leading `~/` in either variable is the user's home directory. The app id a client
    /// sends as `X-LastDB-App` is the caller's choice, else `app_env` (`LASTDB_APP`) when set
    /// and not empty. A request on `app_socket` without an app id is refused by the node.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct SocketRule {
        pub path_env: &'static str,
        pub home_env: &'static str,
        /// Path of the default home relative to the user's home directory.
        pub default_home: &'static str,
        pub owner_socket: &'static str,
        pub app_socket: &'static str,
        pub app_env: &'static str,
    }

    /// The one socket rule of every client.
    pub const SOCKET_RULE: SocketRule = SocketRule {
        path_env: "LASTDB_SOCKET_PATH",
        home_env: "LASTDB_HOME",
        default_home: ".lastdb",
        owner_socket: OWNER_SOCKET_FILE_NAME,
        app_socket: APP_SOCKET_FILE_NAME,
        app_env: "LASTDB_APP",
    };
}

/// Maximum request body accepted on `apps.sock` (8 MiB).
pub const APP_MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
/// Maximum number of reads in one `POST /app/v6/read` request.
pub const READS_PER_REQUEST: usize = 64;
/// Default page size for `/app/v6/read` when `limit` is omitted.
pub const READ_PAGE_DEFAULT: usize = 100;
/// Maximum page size for `/app/v6/read`; larger values are capped here.
pub const READ_PAGE_CAP: usize = 1000;
/// Maximum number of mutations in one `POST /app/v6/write` request.
pub const MAX_MUTATIONS: usize = 1024;
/// Default page size for `POST /app/v6/x/changes` when `limit` is omitted.
pub const CHANGES_PAGE_DEFAULT: usize = 500;
/// Maximum page size for `POST /app/v6/x/changes`; larger values are capped here.
pub const CHANGES_PAGE_CAP: usize = 500;
/// Number of newest change entries retained per database.
pub const CHANGES_KEPT: u64 = 250_000;
/// Maximum entries in an app manifest or listing `read` / `write` / `extensions` list.
pub const MANIFEST_ACCESS_ENTRIES: usize = 256;
/// Maximum number of registered app grants in `app-grants.json`.
pub const MAX_REGISTERED_APPS: usize = 256;
/// Maximum byte length of a schema name in an app manifest or listing.
pub const MAX_SCHEMA_NAME_BYTES: usize = 128;
/// Maximum byte length of an extension name in an app manifest or listing.
pub const MAX_EXTENSION_NAME_BYTES: usize = 40;
/// Maximum byte length of a database selector (`DatabaseName` / `DatabaseSelector`).
pub const MAX_DATABASE_SELECTOR_BYTES: usize = 64;
/// The characters of a database selector: ASCII letters, digits, hyphen and underscore.
pub const DATABASE_SELECTOR_PATTERN: &str = "^[A-Za-z0-9_-]+$";
/// The characters of a schema or extension name in an app manifest or listing.
pub const MANIFEST_NAME_PATTERN: &str = "^[A-Za-z0-9_./-]+$";
/// An app id: 1 to 40 lowercase ASCII letters, digits or hyphens.
pub const APP_ID_PATTERN: &str = "^[a-z0-9-]{1,40}$";
/// 64 lowercase hex characters: a node key, a database id, an entry hash.
pub const HEX_64_PATTERN: &str = "^[0-9a-f]{64}$";
/// A lowercase hyphenated UUID: the `Idempotency-Key` of a write.
pub const UUID_PATTERN: &str = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";
/// Visible ASCII: the `Idempotency-Key` of a database create or grant.
pub const VISIBLE_ASCII_PATTERN: &str = "^[!-~]+$";
/// A process id above 1, in decimal: `X-LastDB-Consumer-Pid`.
pub const PROCESS_ID_PATTERN: &str = "^([2-9]|[1-9][0-9]+)$";
/// Maximum byte length of an inline file attached to a record (64 KiB).
pub const MAX_INLINE_FILE_BYTES: usize = 64 * 1024;
/// Maximum byte length of an owner `file_dir` or grant `data` directory path.
pub const MAX_DIR_PATH_BYTES: usize = 4096;
/// Maximum byte length of a whole-database create `Idempotency-Key`.
pub const MAX_CREATE_IDEMPOTENCY_KEY_BYTES: usize = 128;
/// Shortest allowed grant period in milliseconds (1 second).
pub const MIN_GRANT_PERIOD_MS: u64 = 1_000;
/// Default grant period in milliseconds (24 hours).
pub const DEFAULT_GRANT_PERIOD_MS: u64 = 24 * 60 * 60 * 1000;
/// Longest allowed grant period in milliseconds (366 days).
pub const MAX_GRANT_PERIOD_MS: u64 = 366 * 24 * 60 * 60 * 1000;
/// `Retry-After` seconds reported when a joined database is waiting for its birth entry.
pub const CREATION_PENDING_RETRY_SECS: u64 = 5;
/// `Retry-After` seconds reported when an alternate key is still being filled.
pub const KEY_FILLING_RETRY_SECS: u64 = 1;
/// `Retry-After` seconds reported when a share/chain operation asks the caller to retry.
pub const SHARE_RETRY_AFTER_SECS: u64 = 2;
/// Milliseconds a caller waits before it retries a write refused with `upgrading`.
pub const UPGRADING_RETRY_AFTER_MS: u64 = 5_000;
/// Milliseconds a client waits for one run of a call before it gives up (the SDKs' default
/// timeout). The OpenAPI snapshot carries it as `x-lastdb-retry.timeout_ms`.
pub const DEFAULT_CALL_TIMEOUT_MS: u64 = 30_000;
