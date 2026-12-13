//! LastDB Unix-socket protocol version, capability, and extension constants.
//!
//! These constants are the only hand-edited interface version numbers.
//! `scripts/lints/api_surface.py` and the release workflows read them from this file.

use serde::{Deserialize, Serialize};

/// The version of the owner socket and the CLI of one LastDB build.
///
/// Any change to the owner document or the socket surface changes this number in the same
/// change, and the number changes with nothing else. The `lastdb` CLI and the daemon are one
/// build and agree on it. Nothing outside that build compares it: an app and an SDK check
/// [`APP_API_VERSION`] only.
pub const API_VERSION: u32 = 72;

/// The app API version an installed app is built against.
///
/// An app declares it as `app_api_version` in `lastdb-app.json`. The registry files a
/// listing under it. A node binds only an app that declares this exact version; any
/// other value is refused with `version_mismatch`.
///
/// Within one version, every route and type of the app document that exists stays as it
/// is; a new route, action or type is an addition. A change to something that exists, or
/// a removal, raises this number in the same change.
pub const APP_API_VERSION: u32 = 5;

/// One closed list of wire names: the enum of the names, its `ALL`, and the same names as
/// text. This macro call is the only place a name is written; `scripts/lints/api_surface.py`
/// reads the names from it.
macro_rules! closed_names {
    ($(#[$meta:meta])* $name:ident, $all:ident { $($variant:ident => $wire:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        pub enum $name {
            $(#[serde(rename = $wire)] $variant,)+
        }

        impl $name {
            /// Every name, in the order the node reports them.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// The wire name.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire,)+
                }
            }
        }

        /// The wire names of the list, in the order the node reports them.
        pub const $all: &[&str] = &[$($wire,)+];
    };
}

closed_names! {
    /// A capability the node advertises on `/health`, `/api/version` and `/app/version`. The
    /// list is closed and sorted.
    Capability, CAPABILITIES {
        AtomicOwnedMutationsV1 => "atomic_owned_mutations_v1",
        CompoundAlternateKeysV1 => "compound_alternate_keys_v1",
        IndependentHashRangeV1 => "independent_hash_range_v1",
        NamedSchemaWriteGrantsV1 => "named_schema_write_grants_v1",
        OwnedAppSchemasV1 => "owned_app_schemas_v1",
        WholeDatabaseCreateRetryV1 => "whole_database_create_retry_v1",
    }
}

closed_names! {
    /// An app API extension served under `/app/x/<name>`. The list is closed and sorted.
    Extension, EXTENSIONS {
        AppBind => "app_bind",
        Changes => "changes",
        Databases => "databases",
        Mailbox => "mailbox",
    }
}

/// Optional discovery. Operation IDs are open-ended so older clients can ignore new names.
/// This is a list of implemented operations. Each call still needs the appropriate grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppFeaturesReply {
    /// Sorted app operation IDs from the route table. Owner-only operations never appear.
    pub operations: Vec<String>,
}

/// `GET /app/version` reply body: what an app checks before it calls the node. It carries the
/// app API version and never the build's own `api_version`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppVersionReply {
    /// The one app API version this node binds.
    pub app_api_version: u32,
    /// This node's signing key (Ed25519), 64 lowercase hex characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("pattern" = crate::limits::HEX_64_PATTERN))
    )]
    pub node_key: String,
    /// The build of the node that answers.
    pub build: String,
    pub capabilities: Vec<Capability>,
    pub extensions: Vec<Extension>,
}
