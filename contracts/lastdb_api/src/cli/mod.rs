//! The `--json` output of `lastdb` CLI commands that other programs read.
//!
//! Each command prints exactly one of these types. Like the socket types, every output is
//! closed (`deny_unknown_fields`), so a reader that parses it fails loudly on a shape change.
//! `CliStatusJson` and `CliOpsJson` live in `sdk_routes`. Outputs that embed types of
//! other crates (signed registry listings, install receipts, revocations) stay typed in the
//! CLI, because this crate depends on nothing but serde.

pub mod cloud;

/// Register every CLI output type in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<crate::CliStatusJson>();
    cloud::register_schemas(generator);
}
