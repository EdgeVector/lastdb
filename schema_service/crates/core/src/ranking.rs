//! Signed registry rank documents (`v1/rank/{channel}/api/1/rank.signed.json`
//! and `v1/rank/{channel}/api/1.json`).
//!
//! Ranking is computed only from signed app manifests. This module verifies the
//! KMS envelope with the pinned registry list key (same as signed lists) and
//! exposes per-schema score, link counts, and using apps for advice.

use app_identity_crypto::{
    verify_detached_index_signature_with_key, verify_index_envelope_with_key, VerifyingKey,
    LIST_CHANNELS, MAX_LIST_BYTES,
};
use lastdb_cloud_api::registry::{RankDocumentDto, RANK_DOCUMENT_VERSION};
use serde::Serialize;
use std::collections::BTreeMap;
use std::ops::Deref;

pub use lastdb_cloud_api::registry::{
    RankLinksDto as RankLinks, RankedAppDto as RankedApp, RankedSchemaDto as RankedSchema,
};

/// Verified `v1/rank/{channel}/api/1.json` document.
///
/// Holds the wire [`RankDocumentDto`] directly plus a schema-name index.
#[derive(Debug, Clone, Serialize)]
pub struct RankDocument {
    /// Wire document from the registry.
    #[serde(flatten)]
    pub dto: RankDocumentDto,
    #[serde(skip)]
    by_schema: BTreeMap<String, usize>,
}

impl Deref for RankDocument {
    type Target = RankDocumentDto;

    fn deref(&self) -> &Self::Target {
        &self.dto
    }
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
        verify_detached_index_signature_with_key(bytes, signature_bytes, trust, MAX_LIST_BYTES)?;
        Self::parse_verified(bytes, channel, api_version)
    }

    /// Decode an atomic `{ payload, signature }` signed rank bundle, verify it
    /// against the pinned registry list key, and parse the rank document.
    pub fn load_bundle(
        envelope_bytes: &[u8],
        trust: &VerifyingKey,
        channel: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        let bytes = verify_index_envelope_with_key(envelope_bytes, trust, MAX_LIST_BYTES)?;
        Self::parse_verified(&bytes, channel, api_version)
    }

    fn parse_verified(bytes: &[u8], channel: &str, api_version: u32) -> Result<Self, String> {
        let dto: RankDocumentDto =
            serde_json::from_slice(bytes).map_err(|e| format!("invalid registry rank: {e}"))?;
        let by_schema = dto
            .schemas
            .iter()
            .enumerate()
            .map(|(index, row)| (row.name.clone(), index))
            .collect();
        let document = Self { dto, by_schema };
        document.validate(channel, api_version)?;
        Ok(document)
    }

    /// Score, links, and using apps for one schema name.
    #[must_use]
    pub fn schema(&self, name: &str) -> Option<&RankedSchema> {
        self.by_schema
            .get(name)
            .and_then(|&index| self.dto.schemas.get(index))
    }

    /// Every schema row, keyed by name.
    #[must_use]
    pub fn schemas_by_name(&self) -> BTreeMap<&str, &RankedSchema> {
        self.dto
            .schemas
            .iter()
            .map(|row| (row.name.as_str(), row))
            .collect()
    }

    fn validate(&self, channel: &str, api_version: u32) -> Result<(), String> {
        if self.dto.rank_version != RANK_DOCUMENT_VERSION
            || self.dto.channel != channel
            || self.dto.api_version != api_version
            || api_version != 1
            || !LIST_CHANNELS.contains(&channel)
        {
            return Err(
                "registry rank does not match the requested channel and app API version".into(),
            );
        }
        let mut seen_apps = std::collections::HashSet::new();
        for app in &self.dto.apps {
            if !app_identity_crypto::valid_app_id(&app.app_id) || !seen_apps.insert(&app.app_id) {
                return Err("registry rank has an invalid or duplicate app row".into());
            }
        }
        let mut seen_schemas = std::collections::HashSet::new();
        for schema in &self.dto.schemas {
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
pub fn rank_bundle_path(channel: &str, api_version: u32) -> String {
    format!("{channel}/api/{api_version}/rank.signed.json")
}
