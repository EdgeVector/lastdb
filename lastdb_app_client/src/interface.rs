//! Every app API call of `contracts/snapshots/lastdb-app-api.openapi.json` and the function of
//! this crate that makes it.
//!
//! `scripts/lints/sdk_interface.py` fails when a call has no row, a row names a call the node no
//! longer serves, or a named function does not exist. The TypeScript SDK holds the same table
//! (`lastdb_app_sdk/src/interface.ts`). `databases.<action>` is one action of
//! `POST /v1/x/databases`; [`crate::Client::databases`] sends any of them, and each named helper
//! in `databases.rs` sends one.

/// Call and function, one row each.
pub const CALLS: &[(&str, &str)] = &[
    // sdk-calls:begin
    ("read", "Client::read"),
    ("write", "Client::write"),
    ("app_bind", "Client::app_bind"),
    ("changes", "Client::changes"),
    ("mailbox", "Client::mailbox"),
    ("databases.list", "Client::list_databases"),
    ("databases.create", "Client::create_database"),
    ("databases.accept", "Client::accept_database"),
    ("databases.schemas", "Client::list_schemas"),
    ("databases.declare_schema", "Client::declare_schema"),
    ("databases.grant", "Client::grant_member"),
    ("databases.remove_member", "Client::remove_member"),
    ("databases.grants", "Client::list_grants"),
    ("databases.heads", "Client::list_heads"),
    ("databases.relays", "Client::list_relays"),
    ("databases.bootstrap_relay", "Client::bootstrap_relay"),
    ("databases.share_link", "Client::share_link"),
    ("databases.write_status", "Client::write_status"),
    ("databases.publication_status", "Client::publication_status"),
    // sdk-calls:end
];
