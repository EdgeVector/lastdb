//! The `--json` output of `lastdb` CLI commands that other programs read.
//!
//! Each command prints exactly one of these types, `CliStatusJson`, `CliOpsJson` or
//! `CliOpsSinceJson` of `sdk_routes`, or a socket reply type as the node sent it. Like the
//! socket types, every output is closed (`deny_unknown_fields`), so a reader that parses it
//! fails loudly on a shape change. This crate depends on nothing but serde: a small output
//! that shows a type of another crate restates the fields it prints, and an output that
//! embeds a whole document of another contract (an install receipt, a signed registry
//! document) takes that document as a type parameter (`app_outputs`). The owner OpenAPI
//! generator fills the parameters with the contract types, so every output is in
//! `lastdb-owner-api.openapi.json`.

pub mod app;
pub mod app_local;
pub mod app_outputs;
pub mod cloud;
pub mod developer;
pub mod home;
pub mod node;
pub mod upgrade;

/// Register every CLI output type in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<crate::CliStatusJson>();
    let _ = generator.subschema_for::<crate::CliOpsSinceJson>();
    let _ = generator.subschema_for::<app_outputs::PreviewFailed>();
    app::register_schemas(generator);
    app_local::register_schemas(generator);
    cloud::register_schemas(generator);
    developer::register_schemas(generator);
    home::register_schemas(generator);
    node::register_schemas(generator);
    upgrade::register_schemas(generator);
}
