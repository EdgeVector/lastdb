//! LastDB Unix-socket protocol version, capability, and extension constants.
//!
//! These constants are the only hand-edited interface version numbers.
//! `scripts/lints/api_surface.py` and the release workflows read them from this file.

/// The `lastdbd` Unix-socket protocol version.
///
/// There is exactly one version. Any change to a request, reply, error or route type in
/// this crate (any change to the generated OpenAPI documents) changes this number in the
/// same change. A client and a node agree on it; there is no supported range.
pub const API_VERSION: u32 = 56;

/// The app API version an installed app is built against.
///
/// An app declares it as `app_api_version` in `lastdb-app.json`. The registry files a
/// listing under it. A node binds only an app that declares this exact version; any
/// other value is refused with `version_mismatch`.
pub const APP_API_VERSION: u32 = 2;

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
/// command.
pub const LAUNCHER_EXTENSIONS: &[&str] = &["dependency_data"];
