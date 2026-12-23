//! LastDB Unix-socket protocol version, capability, and extension constants.
//!
//! These constants are the only hand-edited interface version numbers.
//! `scripts/lints/api_surface.py` and the release workflows read them from this file.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The owner socket version and the app API version, each written once. The version
/// constants and the route prefixes expand these, so a route's path version and its contract
/// version cannot differ (`scripts/ci/route_versions.py`).
#[doc(hidden)]
#[macro_export]
macro_rules! owner_api_version {
    () => {
        2
    };
}

/// See [`owner_api_version`].
#[doc(hidden)]
#[macro_export]
macro_rules! app_api_version {
    () => {
        6
    };
}

/// The owner route path of `$rest`, as a literal: `/api/v<API_VERSION>/<rest>`.
#[doc(hidden)]
#[macro_export]
macro_rules! owner_path {
    ($rest:expr) => {
        concat!("/api/v", $crate::owner_api_version!(), $rest)
    };
}

/// The app route path of `$rest`, as a literal: `/app/v<APP_API_VERSION>/<rest>`.
#[doc(hidden)]
#[macro_export]
macro_rules! app_path {
    ($rest:expr) => {
        concat!("/app/v", $crate::app_api_version!(), $rest)
    };
}

/// The version of the owner socket and the CLI `--json` documents of one LastDB build.
///
/// It is a contract version like the others: it rises only when something that exists in the
/// owner document changes or is removed. A new route, action or type is an
/// addition and keeps the number (`scripts/ci/route_versions.py` refuses a rise with no
/// change or removal). The `lastdb` CLI and the daemon are one build and agree on it. Owner SDK
/// methods check it before administrative calls. App clients check [`APP_API_VERSION`] only.
/// Every owner route is under [`OWNER_PREFIX`].
///
/// It was reset to 1 on 2026-12-15 (decision-2026-12-15-route-path-version-equals-contract-version):
/// before then it rose on every change, additions included, and reached 72. A daemon of that
/// era serves no versioned owner path, so a small number never matches one of them. The
/// pre-freeze batch raised it to 2 once, with APP_API_VERSION 6.
pub const API_VERSION: u32 = owner_api_version!();

/// The app API version an installed app is built against.
///
/// An app declares it as `app_api_version` in `lastdb-app.json`. The registry files a
/// listing under it. A node binds only an app that declares this exact version; any
/// other value is refused with `version_mismatch`.
///
/// Within one version, every route and type of the app document that exists stays as it
/// is; a new route, action or type is an addition. A change to something that exists, or
/// a removal, raises this number in the same change. Every app route is under [`APP_PREFIX`].
pub const APP_API_VERSION: u32 = app_api_version!();

/// The path prefix of every owner route: `/api/v<API_VERSION>`.
pub const OWNER_PREFIX: &str = concat!("/api/v", owner_api_version!());

/// The path prefix of every app route: `/app/v<APP_API_VERSION>`.
pub const APP_PREFIX: &str = concat!("/app/v", app_api_version!());

/// One list of wire names: the enum of the names, its `ALL`, and the same names as text. The
/// node sends only the names of `ALL`; a reader takes a newer name as `Unknown`. This macro call is the only place a name is written; `scripts/lints/api_surface.py`
/// reads the names from it.
macro_rules! closed_names {
    ($(#[$meta:meta])* $name:ident, $all:ident { $($variant:ident => $wire:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
        #[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
        pub enum $name {
            $(#[serde(rename = $wire)] $variant,)+
            /// A name this build does not know: a newer node sent it. Never sent.
            #[serde(other, skip_serializing)]
            #[cfg_attr(feature = "schema", schemars(skip))]
            Unknown,
        }

        impl $name {
            /// Every name, in the order the node reports them.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// The wire name.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Unknown => "unknown",
                }
            }
        }

        /// The wire names of the list, in the order the node reports them.
        pub const $all: &[&str] = &[$($wire,)+];
    };
}

closed_names! {
    /// An app API extension served under `/app/v6/x/<name>`. The list is sorted; a newer node may
    /// name more.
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppFeaturesReply {
    /// Sorted app operation IDs from the route table. Owner-only operations never appear.
    pub operations: Vec<String>,
    /// Sorted action names by app operation ID. Older nodes may omit this map.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "BTreeMap<String, Vec<String>>"))]
    pub actions: Option<BTreeMap<String, Vec<String>>>,
    /// Explicitly supported optional request fields by operation. Older nodes may omit this map.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "BTreeMap<String, Vec<String>>"))]
    pub request_options: Option<BTreeMap<String, Vec<String>>>,
}

/// `GET /app/v6/version` reply body: what an app checks before it calls the node. It carries the
/// app API version and never the build's own `api_version`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppVersionReply {
    /// The one app API version this node binds.
    pub app_api_version: u32,
    /// This node's signing key (Ed25519), 64 lowercase hex characters.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("pattern" = crate::limits::HEX_64_PATTERN))
    )]
    pub signer: String,
    /// The build of the node that answers.
    pub build: String,
    pub extensions: Vec<Extension>,
}
