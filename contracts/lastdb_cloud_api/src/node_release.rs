//! Canonical signed node release list contract (`GET /v5/node/{channel}/{target}.json`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Signed node release list path template (`GET`, paired with `.sig`).
pub const NODE_LIST_PATH_TEMPLATE: &str = cloud_path!("/node/{channel}/{target}.json");
/// Detached signature for the signed node release list.
pub const NODE_LIST_SIG_PATH_TEMPLATE: &str = cloud_path!("/node/{channel}/{target}.json.sig");

/// Node release endpoint relative to the registry origin.
#[must_use]
pub fn node_base_path() -> &'static str {
    crate::route::bundle_parts(NODE_LIST_PATH_TEMPLATE).0
}

/// Object keys relative to the configured node index, in list and signature order.
#[must_use]
pub fn list_object_paths(channel: &str, target: &str) -> (String, String) {
    use crate::route::{bundle_parts, NodeListRoute, NodeListSigRoute, Route};
    let render = |template| {
        bundle_parts(template)
            .1
            .replace("{target}", target)
            .replace("{channel}", channel)
    };
    (render(NodeListRoute::PATH), render(NodeListSigRoute::PATH))
}

/// Supported node release list grammar version.
pub const NODE_LIST_VERSION: u32 = 1;
/// Fixed `kind` discriminator value in [`NodeList`].
pub const NODE_LIST_KIND: &str = "lastdb-node";
/// Maximum downloaded byte size for a node release list or its `.sig` envelope (256 KiB).
pub const MAX_NODE_LIST_BYTES: u64 = 262_144;
/// Recognized target triples for node release lists.
pub const NODE_TARGETS: [&str; 3] = [
    "aarch64-apple-darwin",
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
];

/// Signed node release list served at `GET /v5/node/{channel}/{target}.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NodeList {
    pub list_version: u32,
    pub kind: String,
    pub channel: String,
    pub target: String,
    pub generated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    pub seq: u64,
    pub releases: Vec<Release>,
}

/// One candidate or withdrawn LastDB node release inside [`NodeList`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
pub struct Binary {
    pub name: String,
    pub sha256: String,
    pub size: u64,
}

/// Staged rollout window inside [`Release`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Rollout {
    pub percent: u64,
    pub started_at: String,
}
