//! Catalog schema examples ordered by field overlap and signed rank usage.

use super::{
    draft, finding, matching, AdviceEvidence, AdviceFinding, AdviceKind, Draft,
    SchemaAdviceRequest, SchemaAdviceResponse, SchemaProvenance,
};
use crate::ranking::RankedSchema;
use schema_types::DeclarativeSchemaDefinition;
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// One normalized definition from a publisher schema push, with listing provenance.
pub struct CatalogSchema<'a> {
    /// Stored definition that matched the listing.
    pub definition: &'a DeclarativeSchemaDefinition,
    /// Publishing app id.
    pub app_id: &'a str,
    /// Public GitHub source of the listing.
    pub source: &'a str,
    /// Listed commit.
    pub sha: &'a str,
    /// Listing channel.
    pub channel: &'a str,
    /// App API version of the listing.
    pub api_version: u32,
    /// Verified rank row for this schema name, when the advisor loaded rank data.
    pub rank: Option<&'a RankedSchema>,
}

impl SchemaAdviceResponse {
    /// Add up to three schema examples using distinctly named matching fields.
    ///
    /// Ranked catalog rows order suggestions and supply usage evidence. When
    /// `canonical_names` is set, widely used non-canonical shared field names
    /// become promotion-candidate findings (never auto-promoted).
    pub fn add_catalog_examples<'a>(
        &mut self,
        request: &SchemaAdviceRequest,
        catalog: impl IntoIterator<Item = CatalogSchema<'a>>,
        canonical_names: Option<&HashSet<&str>>,
    ) {
        let Ok(draft) = draft(&request.schema) else {
            return;
        };
        let fields: BTreeSet<_> = draft.fields.iter().map(String::as_str).collect();
        if fields.len() < 2 {
            return;
        }
        let normalized: Vec<_> = fields
            .iter()
            .map(|&field| (field, matching::field_name(field)))
            .collect();

        let mut matches = Vec::new();
        for row in catalog {
            if request.app_id.as_deref() == Some(row.app_id) {
                continue;
            }
            let Some(id) = row.definition.identity_hash.as_deref() else {
                continue;
            };
            let candidate: BTreeSet<_> = row
                .definition
                .fields
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
            let shared_names = shared_field_names(&draft, &normalized, &candidate, row.definition);
            let shared = shared_names.len();
            if shared >= 2 && shared * 2 >= fields.len() {
                let overlap = shared * 1024 / (fields.len() + candidate.len() - shared);
                let rank_score = row.rank.map_or(0, |rank| rank.score);
                matches.push((rank_score, overlap, shared, shared_names, id, row));
            }
        }
        matches.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| (&a.5.definition.name, a.4).cmp(&(&b.5.definition.name, b.4)))
        });
        let mut seen = HashSet::new();
        let mut promoted = HashSet::new();
        let mut kept = 0usize;
        for (_, _, shared, shared_names, id, row) in matches {
            if !seen.insert((id, row.definition.name.as_str())) {
                continue;
            }
            kept += 1;
            if kept > 3 {
                break;
            }
            self.findings
                .push(similar_finding(&row, id, shared, fields.len()));
            if let (Some(canonical), Some(rank)) = (canonical_names, row.rank) {
                if rank.score == 0 && rank.apps.len() < 2 {
                    continue;
                }
                for field in shared_names {
                    if canonical.contains(field) || !promoted.insert(field) {
                        continue;
                    }
                    self.findings.push(finding(
                        AdviceKind::PromotionCandidate,
                        field,
                        format!(
                            "`{field}` is widely used in ranked schema `{}` (score {}, {} apps) but is not canonical; consider proposing it for the vocabulary.",
                            row.definition.name,
                            rank.score,
                            rank.apps.len()
                        ),
                        rank_evidence(rank),
                    ));
                }
            }
        }
    }
}

fn shared_field_names<'a>(
    draft: &Draft,
    fields: &[(&'a str, matching::FieldName)],
    candidate: &BTreeSet<&str>,
    definition: &DeclarativeSchemaDefinition,
) -> Vec<&'a str> {
    let mut by_name = BTreeMap::<_, Vec<_>>::new();
    for &field in candidate {
        by_name
            .entry(matching::field_name(field).normalized)
            .or_default()
            .push(field);
    }
    let mut matched = BTreeSet::new();
    let mut names = Vec::new();
    for (field, name) in fields {
        let Some(candidates) = by_name.get(name.normalized.as_str()) else {
            continue;
        };
        let agrees = candidates.iter().any(|&other| {
            draft
                .types
                .get(*field)
                .is_none_or(|expected| definition.field_types.get(other) == Some(expected))
                && matching::descriptions_compatible(
                    draft.descriptions.get(*field).map(String::as_str),
                    definition.field_descriptions.get(other).map(String::as_str),
                )
        });
        if agrees && matched.insert(name.normalized.as_str()) {
            names.push(*field);
        }
    }
    names
}

fn rank_evidence(rank: &RankedSchema) -> AdviceEvidence {
    AdviceEvidence {
        rank_score: Some(rank.score),
        rank_links: Some(rank.links),
        rank_apps: Some(rank.apps.clone()),
        ..AdviceEvidence::default()
    }
}

fn similar_finding(
    row: &CatalogSchema<'_>,
    id: &str,
    shared: usize,
    total: usize,
) -> AdviceFinding {
    let mut evidence = AdviceEvidence {
        schema: Some(SchemaProvenance {
            app_id: row.app_id.to_owned(),
            schema_name: row.definition.name.clone(),
            identity_hash: id.to_owned(),
            source: row.source.to_owned(),
            sha: row.sha.to_owned(),
            channel: row.channel.to_owned(),
            api_version: row.api_version,
            app_api_version: Some(row.api_version),
        }),
        ..AdviceEvidence::default()
    };
    if let Some(rank) = row.rank {
        evidence.rank_score = Some(rank.score);
        evidence.rank_links = Some(rank.links);
        evidence.rank_apps = Some(rank.apps.clone());
    }
    let rank_note = row.rank.map_or(String::new(), |rank| {
        format!(
            " Rank score {}; {} apps use it.",
            rank.score,
            rank.apps.len()
        )
    });
    AdviceFinding {
        kind: AdviceKind::SimilarSchema,
        field: None,
        message: format!(
            "`{}` from `{}` matches {shared} of {total} draft fields.{rank_note}",
            row.definition.name, row.app_id
        ),
        evidence,
    }
}
