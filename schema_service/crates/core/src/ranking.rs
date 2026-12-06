//! Signed registry rank documents (`v1/rank/{channel}/api/1/rank.signed.json`
//! and `v1/rank/{channel}/api/1.json`).
//!
//! Ranking is computed only from signed app manifests. This module verifies the
//! KMS envelope with the pinned registry list key (same as signed lists) and
//! exposes per-schema score, link counts, and using apps for advice.

use app_identity_crypto::{
    verify_signed_bytes, IndexSignature, VerifyingKey, LIST_CHANNELS, MAX_LIST_BYTES,
};
use exemem_cloud_api::registry::{RankDocumentDto, RANK_DOCUMENT_VERSION};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub use exemem_cloud_api::registry::{
    RankLinksDto as RankLinks, RankedAppDto as RankedApp, RankedSchemaDto as RankedSchema,
};

/// Verified `v1/rank/{channel}/api/1.json` document.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RankDocument {
    /// Rank grammar version. Only [`RANK_DOCUMENT_VERSION`] is accepted.
    pub rank_version: u32,
    /// Channel this document covers.
    pub channel: String,
    /// App API version this document covers. Must be `1`.
    pub api_version: u32,
    /// RFC 3339 UTC time the registry generated the document.
    pub generated_at: String,
    /// Sequence aligned with the channel's api/1 list projection.
    pub seq: u64,
    /// Ranked apps, highest score first.
    pub apps: Vec<RankedApp>,
    /// Ranked schemas, highest score first.
    pub schemas: Vec<RankedSchema>,
    #[serde(skip)]
    by_schema: BTreeMap<String, usize>,
}

impl RankDocument {
    /// Authenticate the exact bytes with the pinned registry list key, then parse.
    pub fn load(
        bytes: &[u8],
        signature_bytes: &[u8],
        trust: &VerifyingKey,
        channel: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        if bytes.len() > MAX_LIST_BYTES || signature_bytes.len() > MAX_LIST_BYTES {
            return Err("registry rank document exceeds 2 MiB".into());
        }
        let signature: IndexSignature =
            serde_json::from_slice(signature_bytes).map_err(|e| e.to_string())?;
        Self::load_with_signature(bytes, &signature, trust, channel, api_version)
    }

    /// Decode an atomic `{ payload, signature }` signed rank bundle, verify it
    /// against the pinned registry list key, and parse the rank document.
    pub fn load_bundle(
        envelope_bytes: &[u8],
        trust: &VerifyingKey,
        channel: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        let (bytes, signature) = app_identity_crypto::decode_signed_bundle(envelope_bytes)?;
        Self::load_with_signature(&bytes, &signature, trust, channel, api_version)
    }

    fn load_with_signature(
        bytes: &[u8],
        signature: &IndexSignature,
        trust: &VerifyingKey,
        channel: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        if bytes.len() > MAX_LIST_BYTES {
            return Err("registry rank document exceeds 2 MiB".into());
        }
        verify_signed_bytes(trust, bytes, signature)?;
        let wire: RankDocumentDto =
            serde_json::from_slice(bytes).map_err(|e| format!("invalid registry rank: {e}"))?;
        let by_schema = wire
            .schemas
            .iter()
            .enumerate()
            .map(|(index, row)| (row.name.clone(), index))
            .collect();
        let document = Self {
            rank_version: wire.rank_version,
            channel: wire.channel,
            api_version: wire.api_version,
            generated_at: wire.generated_at,
            seq: wire.seq,
            apps: wire.apps,
            schemas: wire.schemas,
            by_schema,
        };
        document.validate(channel, api_version)?;
        Ok(document)
    }

    /// Score, links, and using apps for one schema name.
    #[must_use]
    pub fn schema(&self, name: &str) -> Option<&RankedSchema> {
        self.by_schema
            .get(name)
            .and_then(|&index| self.schemas.get(index))
    }

    /// Every schema row, keyed by name.
    #[must_use]
    pub fn schemas_by_name(&self) -> BTreeMap<&str, &RankedSchema> {
        self.schemas
            .iter()
            .map(|row| (row.name.as_str(), row))
            .collect()
    }

    fn validate(&self, channel: &str, api_version: u32) -> Result<(), String> {
        if self.rank_version != RANK_DOCUMENT_VERSION
            || self.channel != channel
            || self.api_version != api_version
            || api_version != 1
            || !LIST_CHANNELS.contains(&channel)
        {
            return Err(
                "registry rank does not match the requested channel and app API version".into(),
            );
        }
        let mut seen_apps = std::collections::HashSet::new();
        for app in &self.apps {
            if !app_identity_crypto::valid_app_id(&app.app_id) || !seen_apps.insert(&app.app_id) {
                return Err("registry rank has an invalid or duplicate app row".into());
            }
        }
        let mut seen_schemas = std::collections::HashSet::new();
        for schema in &self.schemas {
            if schema.name.is_empty()
                || schema.definition_hash.len() != 64
                || !schema
                    .definition_hash
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                || !seen_schemas.insert(schema.name.as_str())
                || schema
                    .apps
                    .iter()
                    .any(|app| !app_identity_crypto::valid_app_id(app))
            {
                return Err("registry rank has an invalid or duplicate schema row".into());
            }
        }
        Ok(())
    }
}

/// Public S3 path for one channel's rank document.
#[must_use]
pub fn rank_document_path(channel: &str) -> String {
    format!("{channel}/api/1.json")
}

/// Public S3 path for one channel's atomic `{ payload, signature }` rank bundle.
#[must_use]
pub fn rank_bundle_path(channel: &str) -> String {
    format!("{channel}/api/1/rank.signed.json")
}
