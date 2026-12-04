//! Per-field replay stamp provenance for additive schema superset merges.
//!
//! Each schema has one metadata row at
//! `signed-replay-winner:schema-fields:<sha256(schema)>` recording the highest
//! `ReplayStamp` that explicitly declared each field (and `purpose_statement`).
//! Preserving field-level provenance makes concurrent 3+-device schema merges
//! order-independent: merging an older field into a newer schema never promotes
//! that field's mark provenance to the newer schema's stamp.

use super::{read_err, Metadata, ReplayStamp, Res, WINNER_SLOT};
use lastdb_model::hex::sha256_hex;
use schema_types::field_keys::FieldKey;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Originating winning `ReplayStamp` for each field (and `purpose_statement`)
/// of an installed schema, plus active marks temporarily deferred when more
/// than `MAX_KEYS` higher-stamped marks are concurrently present.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaReplayFieldWinners {
    #[serde(default)]
    pub fields: BTreeMap<String, ReplayStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<ReplayStamp>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deferred_keys: BTreeMap<String, FieldKey>,
}

impl SchemaReplayFieldWinners {
    /// Build provenance for a schema where every declared field (and optional
    /// non-empty `purpose_statement`) originates at `stamp`.
    #[must_use]
    pub fn from_single<'a>(
        fields: impl IntoIterator<Item = &'a str>,
        has_purpose: bool,
        stamp: &ReplayStamp,
    ) -> Self {
        Self {
            fields: fields
                .into_iter()
                .map(|field| (field.to_owned(), stamp.clone()))
                .collect(),
            purpose: has_purpose.then(|| stamp.clone()),
            deferred_keys: BTreeMap::new(),
        }
    }

    /// Return the effective stamp of `field`, falling back to `schema_fallback`
    /// for homes created before per-field provenance existed.
    #[must_use]
    pub fn stamp_of<'a>(
        &'a self,
        field: &str,
        schema_fallback: Option<&'a ReplayStamp>,
    ) -> Option<&'a ReplayStamp> {
        self.fields.get(field).or(schema_fallback)
    }

    /// Return the effective stamp of `purpose_statement`, falling back to
    /// `schema_fallback` when the stored schema already carries one.
    #[must_use]
    pub fn purpose_stamp<'a>(
        &'a self,
        has_stored_purpose: bool,
        schema_fallback: Option<&'a ReplayStamp>,
    ) -> Option<&'a ReplayStamp> {
        self.purpose
            .as_ref()
            .or_else(|| has_stored_purpose.then_some(schema_fallback).flatten())
    }

    /// Advance per-field provenance after a local schema put at `stamp`.
    #[must_use]
    pub fn advance_local<'a>(
        mut self,
        fields: impl IntoIterator<Item = &'a str>,
        has_purpose: bool,
        stored_winner: Option<&ReplayStamp>,
        stamp: &ReplayStamp,
    ) -> Self {
        for field in fields {
            if self
                .stamp_of(field, stored_winner)
                .is_none_or(|prev| stamp > prev)
            {
                self.fields.insert(field.to_owned(), stamp.clone());
                self.deferred_keys.remove(field);
            } else if !self.fields.contains_key(field) {
                if let Some(prev) = stored_winner {
                    self.fields.insert(field.to_owned(), prev.clone());
                }
            }
        }
        if has_purpose
            && self
                .purpose_stamp(true, stored_winner)
                .is_none_or(|prev| stamp > prev)
        {
            self.purpose = Some(stamp.clone());
        }
        self
    }
}

fn schema_fields_key(schema_name: &str) -> String {
    format!("{WINNER_SLOT}schema-fields:{}", sha256_hex(schema_name))
}

impl Metadata {
    /// Load per-field replay winners for `schema_name`, returning an empty map
    /// when none have been stored yet.
    pub(crate) async fn replay_schema_field_winners(
        &self,
        schema_name: &str,
    ) -> Res<SchemaReplayFieldWinners> {
        self.require_scope().map_err(read_err)?;
        let key = schema_fields_key(schema_name);
        self.store
            .get(key.as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    /// Stage updated per-field replay winners for `schema_name` in the current
    /// write scope.
    pub(crate) async fn stage_replay_schema_field_winners(
        &self,
        schema_name: &str,
        winners: &SchemaReplayFieldWinners,
    ) -> Res {
        let bytes = serde_json::to_vec(winners).map_err(read_err)?;
        self.stage(vec![(schema_fields_key(schema_name), Some(bytes))])
            .await
            .map_err(read_err)
    }

    /// Remove per-field replay winners when a schema is dropped.
    pub(crate) async fn clear_schema_field_winners(&self, schema_name: &str) -> Res {
        self.stage(vec![(schema_fields_key(schema_name), None)])
            .await
            .map_err(read_err)
    }
}
