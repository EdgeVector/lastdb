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

pub use lastdb_api::cli::app_outputs::{AdviceClassification, AdviceKind, SchemaProvenance};

/// Catalog facts behind a finding (`lastdb_api::cli::app_outputs::AdviceEvidence`).
pub type AdviceEvidence = lastdb_api::cli::app_outputs::AdviceEvidence<RankLinks>;
/// One suggestion (`lastdb_api::cli::app_outputs::AdviceFinding`). No finding blocks anything.
pub type AdviceFinding = lastdb_api::cli::app_outputs::AdviceFinding<RankLinks>;

impl From<&DataClassification> for AdviceClassification {
    fn from(label: &DataClassification) -> Self {
        Self {
            sensitivity_level: label.sensitivity_level,
            data_domain: label.data_domain.clone(),
        }
    }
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
    let mut draft = Draft {
        fields: schema.fields.keys().cloned().collect(),
        types: HashMap::new(),
        descriptions: HashMap::new(),
        versions: HashMap::new(),
        classified: BTreeSet::new(),
    };
    for (name, field) in &schema.fields {
        draft
            .types
            .insert(name.clone(), field.field_type.clone().try_into()?);
        if let Some(text) = &field.description {
            draft.descriptions.insert(name.clone(), text.clone());
        }
        if let Some(version) = field.version {
            draft.versions.insert(name.clone(), version);
        }
        if !field.classifications.is_empty() {
            draft.classified.insert(name.clone());
        }
    }
    Ok(draft)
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
