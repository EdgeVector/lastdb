//! Wire DTOs and path constants for signed app/schema rank documents (`v1/rank/*`).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Signed schema/app dependency rank document path template (`GET`, paired with `.sig`).
pub const REGISTRY_RANK_PATH_TEMPLATE: &str = "/v1/rank/{channel}/api/{api_version}.json";
/// Supported signed rank document grammar version.
pub const RANK_DOCUMENT_VERSION: u32 = 1;

// Producers emit every counter, and the published schema keeps them required.
// The reader is lenient: a missing counter reads as zero (see the `Deserialize`
// impl), so a producer that drops a legacy counter cannot make every client
// fail to parse the whole rank document.
/// Link counts in a signed rank document.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankLinksDto {
    /// Legacy wire counter for deployed readers. Current producers always emit zero.
    pub dependency: u64,
    pub reader_writer: u64,
    pub adoption: u64,
    /// Schema-owner opted-in indexer links. Historical signed ranks omit this counter.
    #[serde(default)]
    pub indexer: u64,
}

impl<'de> Deserialize<'de> for RankLinksDto {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(default)]
            dependency: u64,
            #[serde(default)]
            reader_writer: u64,
            #[serde(default)]
            adoption: u64,
            #[serde(default)]
            indexer: u64,
        }
        let wire = Wire::deserialize(deserializer)?;
        Ok(Self {
            dependency: wire.dependency,
            reader_writer: wire.reader_writer,
            adoption: wire.adoption,
            indexer: wire.indexer,
        })
    }
}

/// One ranked app row inside [`RankDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankedAppDto {
    pub app_id: String,
    pub score: u64,
    pub links: RankLinksDto,
}

/// One ranked schema row inside [`RankDocumentDto`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankedSchemaDto {
    pub name: String,
    pub definition_hash: String,
    pub score: u64,
    pub links: RankLinksDto,
    pub apps: Vec<String>,
}

/// Signed rank document served at `GET /v1/rank/{channel}/api/{api_version}.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RankDocumentDto {
    pub rank_version: u32,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub seq: u64,
    pub apps: Vec<RankedAppDto>,
    pub schemas: Vec<RankedSchemaDto>,
}
