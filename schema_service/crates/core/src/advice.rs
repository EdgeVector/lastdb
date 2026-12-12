//! Advice for one draft schema declaration (`POST /v1/advice/schema`).
//!
//! A node declares its schemas locally, so nothing here can block a declare.
//! Advice reads the canonical vocabulary and returns findings: canonical
//! matches, names that mean something else here, near names, name policy
//! problems, missing types, and usual classifications.

use crate::ranking::RankLinks;
use crate::DataClassification;
use lastdb_api::DatabasesSchema;
use schema_types::FieldValueType;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};

mod catalog;
mod findings;
mod matching;

pub use catalog::CatalogSchema;

/// Maximum fields one draft may name before advice refuses it.
const MAX_ADVICE_FIELDS: usize = 512;

/// One draft declaration: one entry of `lastdb-app.json` `schemas`.
///
/// Not a LastDB Cloud or socket route body. The CLI advisor builds this in-process;
/// nothing serves it over HTTP. Left as a local shape (not a `lastdb_cloud_api` DTO).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaAdviceRequest {
    #[serde(default)]
    pub app_id: Option<String>,
    pub schema: DatabasesSchema,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdviceKind {
    CanonicalMatch,
    SameNameDifferentMeaning,
    NearMatch,
    Abbreviation,
    MissingType,
    SuggestedClassification,
    SimilarSchema,
    /// A widely used non-canonical name; never auto-promoted.
    PromotionCandidate,
}

/// Signed registry listing behind a catalog suggestion.
#[derive(Debug, Serialize)]
pub struct SchemaProvenance {
    pub app_id: String,
    pub schema_name: String,
    pub identity_hash: String,
    pub source: String,
    pub sha: String,
    pub channel: String,
    pub api_version: u32,
}

/// Catalog facts behind a finding. Every member is optional.
#[derive(Debug, Default, Serialize)]
pub struct AdviceEvidence {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canonical_field_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_type: Option<FieldValueType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_classification: Option<DataClassification>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<SchemaProvenance>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_score: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_links: Option<RankLinks>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_apps: Option<Vec<String>>,
}

/// One suggestion. No finding blocks anything.
#[derive(Debug, Serialize)]
pub struct AdviceFinding {
    pub kind: AdviceKind,
    /// Field the finding is about; `None` for a schema-level finding.
    pub field: Option<String>,
    pub message: String,
    pub evidence: AdviceEvidence,
}

/// Advisor findings for one draft. Same note as [`SchemaAdviceRequest`]: not a served route body.
#[derive(Debug, Serialize)]
pub struct SchemaAdviceResponse {
    pub findings: Vec<AdviceFinding>,
}

struct Draft {
    fields: Vec<String>,
    types: HashMap<String, FieldValueType>,
    descriptions: HashMap<String, String>,
    versions: HashMap<String, u32>,
    classified: BTreeSet<String>,
}

fn draft(schema: &DatabasesSchema) -> Result<Draft, String> {
    if schema.fields.len() > MAX_ADVICE_FIELDS {
        return Err(format!(
            "schema has {} fields; advice reads at most {MAX_ADVICE_FIELDS}",
            schema.fields.len()
        ));
    }
    Ok(Draft {
        fields: schema.fields.clone(),
        types: schema
            .field_types
            .iter()
            .map(|(name, kind)| (name.clone(), kind.clone().into()))
            .collect(),
        descriptions: schema
            .field_descriptions
            .iter()
            .map(|(name, text)| (name.clone(), text.clone()))
            .collect(),
        versions: schema
            .field_versions
            .iter()
            .map(|(name, version)| (name.clone(), *version))
            .collect(),
        classified: schema.field_classifications.keys().cloned().collect(),
    })
}

fn finding(
    kind: AdviceKind,
    field: &str,
    message: String,
    evidence: AdviceEvidence,
) -> AdviceFinding {
    AdviceFinding {
        kind,
        field: Some(field.to_string()),
        message,
        evidence,
    }
}
