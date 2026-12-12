//! Declarative schema definition, catalog identity hashing, and wire codec.

use crate::{
    compute_field_hash, refuses_identity_downgrade, DeclarativeSchemaType, FieldValueType,
    IdentityRecompute::{self, Recomputed, RefusedDowngrade},
    OwnedDeclaration, IDENTITY_HASH_ALGO_VERSION as BIN_VER,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// A schema definition in its stored form (`lastdb_api::SchemaDefinition` on the
/// wire). A declaration arrives as `lastdb_api::DatabasesSchema` and becomes this
/// type through [`DeclarativeSchemaDefinition::from_declared`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct DeclarativeSchemaDefinition {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub descriptive_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose_statement: Option<String>,
    pub schema_type: DeclarativeSchemaType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_keys: Option<crate::record_keys::RecordKeys>,
    #[serde(default, skip_serializing_if = "crate::is_false")]
    pub file_required: bool,
    #[serde(default)]
    pub fields: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_classifications: HashMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_descriptions: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_interest_categories: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_types: HashMap<String, FieldValueType>,
    /// The fields marked as an alternate key or as sorted (see `field_keys`).
    /// Not part of the identity hash or of the definition id.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_keys: BTreeMap<String, crate::field_keys::FieldKey>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_hashes: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_versions: HashMap<String, u32>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub field_declarations: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_hash_algo_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_app_id: Option<String>,
}

/// The record-key bytes the identity hash covers: `{"primary":..,"alternates":{}}`.
/// The empty `alternates` is part of the hash recipe only (no stored or wire form
/// carries it), so every identity, and every app interface published with one,
/// stays equal to the one a format-16 node computed.
fn identity_keys_bytes(primary: &crate::record_keys::RecordKeyDefinition) -> Vec<u8> {
    #[derive(Serialize)]
    struct IdentityKeys<'a> {
        primary: &'a crate::record_keys::RecordKeyDefinition,
        alternates: lastdb_api::EmptyObject,
    }
    serde_json::to_vec(&IdentityKeys {
        primary,
        alternates: lastdb_api::EmptyObject,
    })
    .expect("record key definitions serialize")
}

impl DeclarativeSchemaDefinition {
    pub fn validate_field_name(name: &str) -> Result<(), String> {
        if matches!(name, "\u{1f}record" | "__record") {
            let msg = format!("field name {name:?} is reserved and is not supported");
            return Err(msg);
        }
        let bad = |c: char| c.is_whitespace() || c.is_control() || matches!(c, ',' | ':');
        if name.is_empty() || name.chars().any(bad) {
            return Err(format!("field name {name:?} must be nonempty and cannot contain whitespace, control characters, commas, or colons"));
        }
        Ok(())
    }

    #[must_use]
    pub fn get_field_type(&self, name: &str) -> &FieldValueType {
        self.field_types.get(name).unwrap_or(&FieldValueType::Any)
    }

    #[must_use]
    pub fn identity_is_newer_than_binary(&self) -> bool {
        let ver = self.identity_hash_algo_version;
        refuses_identity_downgrade(self.identity_hash.as_deref(), ver).is_some()
    }

    #[must_use = "a refused downgrade must be surfaced, not dropped"]
    pub fn recompute_identity_hash_unless_newer(&mut self) -> IdentityRecompute {
        let ver = self.identity_hash_algo_version;
        if let Some(stored) = refuses_identity_downgrade(self.identity_hash.as_deref(), ver) {
            return RefusedDowngrade {
                stored,
                binary: BIN_VER,
            };
        }
        self.compute_identity_hash();
        Recomputed
    }

    pub fn normalize_wire(&mut self) {
        if self.identity_hash.is_none() && self.owner_app_id.is_some() {
            self.compute_identity_hash();
        }
    }

    pub fn validate_owned_schema(&self) -> Result<(), String> {
        let Some(keys) = &self.record_keys else {
            return Err("owned schemas require explicit record_keys".into());
        };
        keys.validate()?;
        if self.schema_type != keys.primary.kind.schema_type() {
            let msg =
                "record_keys require one owned Hash/HashRange layout without field-derived keys";
            return Err(msg.into());
        }
        Ok(())
    }

    /// Check that `next` keeps this installed schema's primary key
    /// ([`crate::record_keys::RecordKeys::check_update`]).
    pub fn check_record_keys_update(&self, next: &Self) -> Result<(), &'static str> {
        match (&self.record_keys, &next.record_keys) {
            (Some(keys), Some(next_keys)) => keys.check_update(next_keys),
            (None, None) => Ok(()),
            _ => Err(crate::record_keys::KEYS_IMMUTABLE),
        }
    }

    pub fn ensure_field_hashes(&mut self) {
        let mut seen = HashSet::new();
        let all = self.fields.iter().flatten().chain(self.field_types.keys());
        let names: Vec<String> = all
            .chain(self.field_descriptions.keys())
            .filter(|n| !self.field_hashes.contains_key(*n) && seen.insert((*n).clone()))
            .cloned()
            .collect();
        for n in names {
            let d = self.field_descriptions.get(&n).map_or("", String::as_str);
            let ver = *self.field_versions.entry(n.clone()).or_insert(1);
            let hash = compute_field_hash(&n, d, self.get_field_type(&n), ver);
            self.field_hashes.insert(n, hash);
        }
    }

    pub fn validate_definition(&self) -> Result<(), String> {
        if self.file_required && self.record_keys.is_none() {
            return Err("file_required needs explicit record keys".into());
        }
        let maps = [
            &self.field_descriptions,
            &self.field_interest_categories,
            &self.field_hashes,
            &self.field_declarations,
        ];
        for f in self
            .fields
            .iter()
            .flatten()
            .chain(self.field_types.keys())
            .chain(self.field_classifications.keys())
            .chain(self.field_versions.keys())
            .chain(maps.into_iter().flat_map(HashMap::keys))
        {
            Self::validate_field_name(f)?;
        }
        if self.record_keys.is_some() {
            self.validate_owned_schema()?;
        }
        self.check_field_keys()
    }

    pub fn compute_identity_hash(&mut self) {
        let Some(keys) = &self.record_keys else {
            (self.identity_hash, self.identity_hash_algo_version) = (None, None);
            return;
        };
        let names = self
            .fields
            .iter()
            .flatten()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let mut hasher = Sha256::new();
        if let Some(app_id) = self.owner_app_id.as_deref().filter(|s| !s.is_empty()) {
            hasher.update(format!("app:{app_id}:").as_bytes());
        }
        let dn = self.descriptive_name.as_deref().filter(|s| !s.is_empty());
        hasher.update(format!("{}:{}", dn.unwrap_or(&self.name), names.join(",")).as_bytes());
        let mut hash = Sha256::new();
        hash.update(disk_format::crypto::SCHEMA_IDENTITY_DOMAIN);
        hash.update(format!("{:x}", hasher.finalize()).as_bytes());
        hash.update(identity_keys_bytes(&keys.primary));
        if self.file_required {
            hash.update(b"\0file-required");
        }
        self.identity_hash = Some(format!("{:x}", hash.finalize()));
        let ver = if self.file_required { BIN_VER } else { 3 };
        self.identity_hash_algo_version = Some(ver);
    }

    pub fn normalize_owned_declaration(
        &mut self,
        ns_label: &str,
        ns: &str,
    ) -> Result<OwnedDeclaration, String> {
        let namespace = ns.trim().to_owned();
        if namespace.is_empty() || namespace.contains('/') {
            let msg = format!("{ns_label} must be non-empty and must not contain '/'");
            return Err(msg);
        }
        let raw = self.name.trim();
        if raw.is_empty() {
            return Err("schema.name must be non-empty".into());
        }
        let local = match raw.split_once('/') {
            Some((owner, loc)) if owner == namespace && !loc.is_empty() => loc,
            Some(_) => {
                let msg = format!("schema.name namespace must match request.{ns_label}");
                return Err(msg);
            }
            None => raw,
        };
        let local_schema_id = format!("{namespace}/{local}");
        self.owner_app_id = Some(namespace.clone());
        let dn = self.descriptive_name.as_deref();
        if dn.is_none_or(|n| n.trim().is_empty()) {
            self.descriptive_name = Some(local.to_owned());
        }
        self.name.clone_from(&local_schema_id);
        self.validate_owned_schema()?;
        self.compute_identity_hash();
        self.validate_definition()
            .map_err(|e| format!("Invalid data: {e}"))?;
        self.require_typed_fields()?;
        Ok(OwnedDeclaration {
            namespace,
            local_schema_id,
        })
    }

    pub(crate) fn require_typed_fields(&self) -> Result<(), String> {
        let fields = self.fields.as_deref().unwrap_or_default();
        if (fields.is_empty() && self.record_keys.is_none())
            || fields.iter().any(|f| f.trim().is_empty())
        {
            return Err("schema.fields must be non-empty without blank names".into());
        }
        let untyped: Vec<&str> = fields
            .iter()
            .map(String::as_str)
            .filter(|&f| !self.field_types.contains_key(f))
            .collect();
        if !untyped.is_empty() {
            return Err(format!(
                "every field needs a type in schema.field_types; these fields have none: {}",
                untyped.join(", ")
            ));
        }
        Ok(())
    }
}

impl PartialEq for DeclarativeSchemaDefinition {
    fn eq(&self, o: &Self) -> bool {
        self.name == o.name
            && self.descriptive_name == o.descriptive_name
            && self.purpose_statement == o.purpose_statement
            && self.schema_type == o.schema_type
            && self.record_keys == o.record_keys
            && self.file_required == o.file_required
            && self.fields == o.fields
            && self.field_classifications == o.field_classifications
            && self.field_descriptions == o.field_descriptions
            && self.field_interest_categories == o.field_interest_categories
            && self.field_types == o.field_types
            && self.field_keys == o.field_keys
            && self.field_hashes == o.field_hashes
            && self.field_declarations == o.field_declarations
            && self.field_versions == o.field_versions
            && self.identity_hash == o.identity_hash
            && self.owner_app_id == o.owner_app_id
    }
}

impl Serialize for DeclarativeSchemaDefinition {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        Self::serialize(self, s)
    }
}

impl<'de> Deserialize<'de> for DeclarativeSchemaDefinition {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::deserialize(d)?
            .finish_decode()
            .map_err(serde::de::Error::custom)
    }
}

impl DeclarativeSchemaDefinition {
    /// Put the keys of the marked fields in place, check the definition, and
    /// compute the identity hash an owned or file schema needs when it has none.
    pub(crate) fn finish_decode(mut self) -> Result<Self, String> {
        self.apply_field_keys()?;
        self.validate_definition()?;
        if self.identity_hash.is_none() && (self.owner_app_id.is_some() || self.file_required) {
            self.compute_identity_hash();
        }
        Ok(self)
    }
}
