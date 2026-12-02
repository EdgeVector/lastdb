//! Signed registry rank documents (`v1/rank/{channel}/api/1.json`).
//!
//! Ranking is computed only from signed app manifests. This module verifies the
//! KMS envelope with the pinned registry list key (same as signed lists) and
//! exposes per-schema score, link counts, and using apps for advice.

use app_identity_crypto::{
    verify_signed_bytes, IndexSignature, VerifyingKey, LIST_CHANNELS, MAX_LIST_BYTES,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Link counts from the dependency graph for one app or schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RankLinks {
    /// Direct manifest `dependencies` edges.
    pub dependency: u64,
    /// Reader → writer edges for a concrete schema.
    pub reader_writer: u64,
    /// Cross-publisher adoption of a schema owned by another app.
    pub adoption: u64,
}

/// One app row in a verified rank document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedApp {
    /// Listed app id.
    pub app_id: String,
    /// Integer-scaled PageRank score.
    pub score: u64,
    /// Outbound link counts by kind.
    pub links: RankLinks,
}

/// One schema row in a verified rank document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedSchema {
    /// Schema name (`owner/Schema`).
    pub name: String,
    /// Definition hash the rank document records for this name.
    pub definition_hash: String,
    /// Sum of contributor app scores.
    pub score: u64,
    /// Link counts that named this schema.
    pub links: RankLinks,
    /// Apps that read or write this schema in the ranked set.
    pub apps: Vec<String>,
}

/// Verified `v1/rank/{channel}/api/1.json` document.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RankDocument {
    /// Rank grammar version. Only `1` is accepted.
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
        verify_signed_bytes(trust, bytes, &signature)?;
        let mut document: Self =
            serde_json::from_slice(bytes).map_err(|e| format!("invalid registry rank: {e}"))?;
        document.validate(channel, api_version)?;
        document.by_schema = document
            .schemas
            .iter()
            .enumerate()
            .map(|(index, row)| (row.name.clone(), index))
            .collect();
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
        if self.rank_version != 1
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
