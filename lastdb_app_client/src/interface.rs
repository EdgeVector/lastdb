//! Every app API call of `lastdb_node/app-api.json` and the function of this crate that makes it.
//!
//! `scripts/lints/sdk_interface.py` fails when a call has no row, a row names a call the node no
//! longer serves, or a named function does not exist. The TypeScript SDK holds the same table
//! (`lastdb_app_sdk/src/interface.ts`). `databases.<action>` is one action of
//! `POST /v1/x/databases`; [`crate::Client::databases`] sends any of them.

/// Call and function, one row each.
pub const CALLS: &[(&str, &str)] = &[
    // sdk-calls:begin
    ("read", "Client::read"),
    ("write", "Client::write"),
    ("changes", "Client::changes"),
    ("databases.list", "Client::databases"),
    ("databases.create", "Client::databases"),
    ("databases.accept", "Client::databases"),
    ("databases.schemas", "Client::list_schemas"),
    ("databases.declare_schema", "Client::databases"),
    ("databases.grant", "Client::databases"),
    ("databases.remove_member", "Client::databases"),
    ("databases.grants", "Client::databases"),
    ("databases.heads", "Client::databases"),
    ("databases.relays", "Client::databases"),
    ("databases.bootstrap_relay", "Client::databases"),
    ("databases.share_link", "Client::databases"),
    ("databases.write_status", "Client::databases"),
    // sdk-calls:end
];
