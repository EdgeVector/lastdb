//! LastDB Unix-socket protocol version, capability, and extension constants.
//!
//! These constants are the only hand-edited interface version numbers.
//! `scripts/lints/api_surface.py` and the release workflows read them from this file.

/// The version of the owner socket and the CLI of one LastDB build.
///
/// Any change to the owner document or the socket surface changes this number in the same
/// change, and the number changes with nothing else. The `lastdb` CLI and the daemon are one
/// build and agree on it. Nothing outside that build compares it: an app and an SDK check
/// [`APP_API_VERSION`] only.
pub const API_VERSION: u32 = 65;

/// The app API version an installed app is built against.
///
/// An app declares it as `app_api_version` in `lastdb-app.json`. The registry files a
/// listing under it. A node binds only an app that declares this exact version; any
/// other value is refused with `version_mismatch`.
///
/// Within one version, every route and type of the app document that exists stays as it
/// is; a new route, action or type is an addition. A change to something that exists, or
/// a removal, raises this number in the same change.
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
