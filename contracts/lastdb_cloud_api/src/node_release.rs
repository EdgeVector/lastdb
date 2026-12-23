//! Canonical signed node release list contract (`GET /node/v2/{channel}/{target}.json`).
//!
//! The tree is versioned by the list's own grammar (`/node/v2`), not by the Cloud API version.
//! The detached `.sig` is an [`crate::registry::IndexSignatureEnvelope`] whose `sig` is Ed25519
//! over `"node.list" ‖ 0x00 ‖ SHA-256(list bytes)`; its `key_id` selects one of the pinned
//! `node_release_keys`.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

macro_rules! node_list_grammar {
    () => {
        2
    };
}

/// Signed node release list path template (`GET`, paired with `.sig`).
pub const NODE_LIST_PATH_TEMPLATE: &str =
    concat!("/node/v", node_list_grammar!(), "/{channel}/{target}.json");
/// Detached signature of the signed node release list (`GET`).
pub const NODE_LIST_SIG_PATH_TEMPLATE: &str = concat!(
    "/node/v",
    node_list_grammar!(),
    "/{channel}/{target}.json.sig"
);

/// Node list tree relative to the registry origin (`/node/v2`).
#[must_use]
pub fn node_base_path() -> &'static str {
    crate::route::bundle_parts(NODE_LIST_PATH_TEMPLATE).0
}

/// Object keys relative to the node list tree, in list and signature order.
#[must_use]
pub fn list_object_paths(channel: &str, target: &str) -> (String, String) {
    let render = |template| {
        crate::route::bundle_parts(template)
            .1
            .replace("{target}", target)
            .replace("{channel}", channel)
    };
    (
        render(NODE_LIST_PATH_TEMPLATE),
        render(NODE_LIST_SIG_PATH_TEMPLATE),
    )
}

/// The grammar of the node release list. It names the tree (`/node/v2`); it is not a field.
pub const NODE_LIST_GRAMMAR: u32 = node_list_grammar!();
/// The `kind` of a node release list, and the label of its signature.
pub const NODE_LIST_KIND: &str = "node.list";
/// Maximum downloaded byte size for a node release list or its `.sig` envelope (1 MiB).
pub const MAX_NODE_LIST_BYTES: u64 = 1_048_576;
/// Recognized target triples for node release lists.
pub const NODE_TARGETS: [&str; 3] = [
    "aarch64-apple-darwin",
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
];

/// Signed node release list served at `GET /node/v2/{channel}/{target}.json`.
///
/// A reader refuses a list whose kind, channel, target or environment differs from what it
/// asked for, or whose `expires_at` has passed. It ignores members it does not know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct NodeList {
    #[cfg_attr(feature = "schema", schemars(extend("const" = NODE_LIST_KIND)))]
    pub kind: String,
    pub channel: String,
    pub target: String,
    pub generated_at: String,
    pub expires_at: String,
    pub environment: String,
    pub seq: u64,
    pub releases: Vec<Release>,
}

/// One candidate or withdrawn LastDB node release inside [`NodeList`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct Release {
    pub version: String,
    pub source_git_oid: String,
    pub published_at: String,
    pub archive_url: String,
    pub archive_sha256: String,
    pub archive_bytes: u64,
    pub binaries: Vec<Binary>,
    pub signing: String,
    pub rollout: Rollout,
    pub status: String,
    /// The app API version this release binds: the `APP_API_VERSION` of its build. A reader
    /// outside LastDB uses it to choose the app list this release reads
    /// (`/lists/v3/{channel}/api/{app_api_version}`). The release states it in its bundle
    /// manifest; a release listed before the member existed has none. The legacy tree that
    /// older builds read never carries it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_api_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawn_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawn_at: Option<String>,
}

impl Release {
    /// Return `true` iff this release is active (`status == "active"`).
    #[must_use]
    pub fn active(&self) -> bool {
        self.status == "active"
    }
}

/// One packaged executable verified inside a release archive (`lastdb` or `lastdbd`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct Binary {
    pub name: String,
    pub sha256: String,
    pub size: u64,
}

/// Staged rollout window inside [`Release`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct Rollout {
    pub percent: u64,
    pub started_at: String,
}
