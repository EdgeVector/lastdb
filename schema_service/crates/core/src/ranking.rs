//! Signed registry rank documents (`/rank/v2/{channel}/api/{api_version}/rank.signed.json`).
//!
//! A rank is filed under one app API version. A reader asks for the version it
//! serves and refuses a document that states another one.
//!
//! Ranking is computed only from signed app manifests. This module verifies the
//! KMS envelope under the label `registry.rank` with the pinned registry list keys (same keys
//! as signed lists), refuses a rank for another environment (the caller checks `expires_at`), and
//! exposes per-schema score, link counts, and using apps for advice.

use app_identity_crypto::{verify_index_envelope, VerifyingKey, LIST_CHANNELS, MAX_LIST_BYTES};
use lastdb_cloud_api::registry::{RankDocumentDto, RANK_KIND};
use serde::Serialize;
use std::collections::BTreeMap;
use std::ops::Deref;

pub use lastdb_cloud_api::registry::{
    RankLinksDto as RankLinks, RankedAppDto as RankedApp, RankedSchemaDto as RankedSchema,
};

/// Verified rank document of one channel and one app API version.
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
    /// Decode an atomic `{ payload, signature }` signed rank bundle, verify it
    /// against the pinned registry list keys, and parse the rank document. The
    /// document must state `channel`, `environment` and `api_version`, the app API
    /// version the caller serves. The caller refuses it once `expires_at` has passed.
    pub fn load_bundle(
        envelope_bytes: &[u8],
        trust: &[VerifyingKey],
        channel: &str,
        environment: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        let bytes = verify_index_envelope(envelope_bytes, trust, RANK_KIND, MAX_LIST_BYTES)?;
        Self::parse_verified(&bytes, channel, environment, api_version)
    }

    fn parse_verified(
        bytes: &[u8],
        channel: &str,
        environment: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        let dto: RankDocumentDto =
            serde_json::from_slice(bytes).map_err(|e| format!("invalid registry rank: {e}"))?;
        let by_schema = dto
            .schemas
            .iter()
            .enumerate()
            .map(|(index, row)| (row.name.clone(), index))
            .collect();
        let document = Self { dto, by_schema };
        document.validate(channel, environment, api_version)?;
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

    fn validate(&self, channel: &str, environment: &str, api_version: u32) -> Result<(), String> {
        if self.dto.kind != RANK_KIND
            || self.dto.channel != channel
            || self.dto.environment != environment
            || self.dto.api_version != api_version
            || !LIST_CHANNELS.contains(&channel)
        {
            return Err(
                "registry rank does not match the requested channel, environment and app API version"
                    .into(),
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

pub use lastdb_cloud_api::registry::rank_bundle_path;
