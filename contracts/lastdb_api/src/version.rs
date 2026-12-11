//! Canonical LastDB Unix-socket protocol version, capability, and extension constants.
//!
//! These constants are the single hand-edited interface version numbers.
//! `scripts/lints/api_surface.py` and the release workflows read them directly from this file.

/// Current `lastdbd` Unix-socket protocol `API_VERSION`.
///
/// `ci-required` fails a change to the socket surface that leaves it unchanged;
/// after an edit run `python3 scripts/lints/api_surface.py --write`.
pub const API_VERSION: u32 = 55;

/// Minimum Unix-socket protocol `api_version` supported by `lastdbd`.
pub const MIN_SUPPORTED_API_VERSION: u32 = 52;

/// Registry listings are filed under this version, not under [`API_VERSION`].
///
/// `APP_API_VERSION` and [`MIN_SUPPORTED_APP_API_VERSION`] change only when
/// `/v1/read`, `/v1/write`, or the extension mechanism changes in a way that
/// breaks an installed app. Adding an extension does not change them. An
/// owner-side socket change does not change them. [`API_VERSION`] stays the
/// socket version for the CLI and the SDK.
pub const APP_API_VERSION: u32 = 1;

/// Lowest app API version whose registry lists this node still reads.
///
/// Same change rule as [`APP_API_VERSION`].
pub const MIN_SUPPORTED_APP_API_VERSION: u32 = 1;

/// Current outbox format version declared by installed apps.
pub const CURRENT_OUTBOX_FORMAT_VERSION: u32 = 1;

/// Minimum outbox format version supported by this node.
pub const MIN_SUPPORTED_OUTBOX_FORMAT_VERSION: u32 = 1;

/// Sorted capability names advertised by `/health` and `/api/version`.
pub const CAPABILITIES: &[&str] = &[
    "atomic_owned_mutations_v1",
    "compound_alternate_keys_v1",
    "independent_hash_range_v1",
    "named_schema_write_grants_v1",
    "owned_app_schemas_v1",
    "whole_database_create_retry_v1",
];

/// Pre-encoded JSON capability map advertised by `/health` and `/api/version`.
pub const CAPABILITIES_JSON: &str = r#"{"owned_app_schemas_v1":true,"atomic_owned_mutations_v1":true,"compound_alternate_keys_v1":true,"independent_hash_range_v1":true,"named_schema_write_grants_v1":true,"whole_database_create_retry_v1":true}"#;

/// App API extensions served under `/v1/x/<name>`.
pub const EXTENSIONS: &[&str] = &["app_bind", "changes", "databases", "mailbox"];

/// Pre-encoded JSON extension array advertised by `/health` and `/api/version`.
pub const EXTENSIONS_JSON: &str = r#"["app_bind","changes","databases","mailbox"]"#;

/// Launcher extensions an app may declare in `access.extensions`.
///
/// They change how the app launcher runs the app on this machine. The node
/// serves no `/v1/x/` route for them, so they are not in [`EXTENSIONS`].
/// `dependency_data`: inside the app's sandbox, each declared dependency may
/// read and write its own data folder, so the app can run that dependency's
/// command (Tom, 2026-12-11).
pub const LAUNCHER_EXTENSIONS: &[&str] = &["dependency_data"];

/// Environment variables set by the LastDB app launcher (`x-lastdb-launcher-environment`).
pub const LAUNCHER_ENVIRONMENT: &[(&str, &str)] = &[
    ("LASTDB_HOME", "Selected node home directory. Location only; app permissions still use the capability socket."),
    (
        "LASTDB_SOCKET_PATH",
        "Absolute path of the per-app capability socket (/tmp/lastdb-app-<uuid>/<N>) bound via POST /api/apps/bind, or <LASTDB_APP_DATA>/tmp/lastdb-unavailable.sock when the daemon is unavailable or the app is unbound.",
    ),
    (
        "LASTDB_APP",
        "The app id from the installed receipt, set on launches and registered lifecycle steps (probe, post_install). The app sends it as the X-LastDB-App header. POST /api/apps/register echoes the app id it was sent, and install sends this id.",
    ),
    (
        "LASTDB_APP_DATA",
        "The app data directory, <apps root>/<app>/data. It stays in place across an upgrade and a launch. The grant records this path at install.",
    ),
    (
        "TMPDIR",
        "Temporary directory the launcher creates at LASTDB_APP_DATA/tmp.",
    ),
];
