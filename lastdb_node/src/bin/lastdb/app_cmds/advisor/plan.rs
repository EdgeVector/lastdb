use schema_types::{
    field_keys::{AlternateKeyMark, FieldKey, OrderBy, OrderPart},
    record_keys::{RecordKeyDefinition, RecordKeyKind, RecordKeys},
    DeclarativeSchemaDefinition, DeclarativeSchemaType, FieldValueType,
};
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// A draft schema exactly as the user wrote it for `lastdb app plan`, `recommend` and
/// `review`. A draft is not yet a declaration: it may lack `record_keys` and may carry
/// install options such as `retention`, so it stays open JSON until the advisor turns it
/// into a declaration. The proposal echoes the user's own properties back unchanged.
pub(crate) type DraftDocument = Value;

/// The top-level properties of a [`DraftDocument`] object.
pub(crate) type DraftObject = Map<String, DraftDocument>;

/// The field values the app supplies on write to fill the primary key.
#[derive(Serialize)]
pub(crate) struct SuppliesOnWrite<'a> {
    pub(crate) primary: PrimarySupply<'a>,
}

/// The fields that fill the primary hash and, for a HashRange primary, its range.
#[derive(Serialize)]
pub(crate) struct PrimarySupply<'a> {
    pub(crate) hash_from: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) range_from: Option<&'a str>,
}

/// A proposed declaration: the draft with its keys filled in, and what the app sends on write.
#[derive(Serialize)]
pub(crate) struct Proposal<'a> {
    pub(crate) declaration: DraftObject,
    pub(crate) app_supplies_on_write: SuppliesOnWrite<'a>,
}

pub(crate) struct Draft {
    input: DraftObject,
    pub(crate) definition: DeclarativeSchemaDefinition,
}

impl Draft {
    pub(crate) fn parse(draft: &DraftDocument) -> Result<Self, String> {
        let mut prepared = draft.clone();
        if let Some(object) = prepared.as_object_mut() {
            object.remove("retention");
        }
        let mut input = prepared
            .as_object()
            .cloned()
            .ok_or("expected a schema object")?;
        let name = input
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if name.trim().is_empty() {
            return Err("give the schema a name".into());
        }
        input
            .entry("schema_type")
            .or_insert_with(|| Value::from("Hash"));
        let definition: DeclarativeSchemaDefinition =
            serde_json::from_value(Value::Object(input.clone()))
                .map_err(|error| error.to_string())?;
        let fields = definition
            .fields
            .as_deref()
            .ok_or("declare the record fields")?;
        for field in fields {
            if !definition.field_types.contains_key(field) {
                return Err(format!("choose a concrete type for {field}"));
            }
        }
        Ok(Self { input, definition })
    }

    pub(crate) fn field_type(&self, field: &str) -> Option<&FieldValueType> {
        self.definition
            .fields
            .as_ref()
            .is_some_and(|fields| fields.iter().any(|declared| declared == field))
            .then(|| self.definition.field_types.get(field))
            .flatten()
    }

    pub(crate) fn proposal<'m>(
        &self,
        keys: RecordKeys,
        field_keys: &BTreeMap<String, FieldKey>,
        mapping: SuppliesOnWrite<'m>,
    ) -> Result<Proposal<'m>, String> {
        keys.validate()?;
        // Deserialize applies field_keys into record_keys.alternates, so compare
        // the primary and the marks (plus any explicit Range alternates).
        let primary_differs = self
            .definition
            .record_keys
            .as_ref()
            .is_some_and(|existing| existing.primary != keys.primary);
        let has_explicit_alternates =
            self.definition
                .record_keys
                .as_ref()
                .is_some_and(|existing| {
                    existing
                        .alternates
                        .values()
                        .any(|alternate| alternate.fields.is_none())
                });
        let field_keys_differ =
            !self.definition.field_keys.is_empty() && self.definition.field_keys != *field_keys;
        if primary_differs || has_explicit_alternates || field_keys_differ {
            return Err(
                "the draft already declares a different key layout; review migration compatibility"
                    .into(),
            );
        }

        let mut candidate = self.definition.clone();
        candidate.schema_type = match keys.primary.kind {
            RecordKeyKind::Hash => DeclarativeSchemaType::Hash,
            RecordKeyKind::HashRange => DeclarativeSchemaType::HashRange,
        };
        candidate.record_keys = Some(keys);
        candidate.field_keys = field_keys.clone();
        candidate.apply_field_keys()?;
        candidate.validate_definition()?;

        let to_json = |value: Result<Value, serde_json::Error>| value.map_err(|e| e.to_string());
        let mut declaration = self.input.clone();
        declaration.insert(
            "schema_type".into(),
            to_json(serde_json::to_value(&candidate.schema_type))?,
        );
        if let Some(keys) = candidate.record_keys.as_ref() {
            declaration.insert(
                "record_keys".into(),
                to_json(serde_json::to_value(lastdb_api::SchemaRecordKeys::from(
                    keys,
                )))?,
            );
        }
        if field_keys.is_empty() {
            declaration.remove("field_keys");
        } else {
            declaration.insert(
                "field_keys".into(),
                to_json(serde_json::to_value(field_keys))?,
            );
        }
        Ok(Proposal {
            declaration,
            app_supplies_on_write: mapping,
        })
    }
}

/// Plan a Hash primary on `id` and mark each `--ordered HASH RANGE` pair as
/// `field_keys[HASH].alternate_key.order_by = [RANGE]`.
pub(crate) fn schema<'a>(
    draft: &DraftDocument,
    id: &'a str,
    ordered: &[String],
) -> Result<Proposal<'a>, String> {
    if draft.get("schema_type").is_some_and(|kind| kind != "Hash") {
        return Err("this planner needs a Hash primary layout".into());
    }
    let draft = Draft::parse(draft)?;
    if draft.field_type(id) != Some(&FieldValueType::String) {
        return Err("choose a stable, unique String field for the primary hash".into());
    }
    let mut field_keys = BTreeMap::new();
    for query in ordered.chunks_exact(2) {
        let (hash, range) = (&query[0], &query[1]);
        if draft.field_type(hash) != Some(&FieldValueType::String) {
            return Err(format!("{hash} needs to be a declared String field"));
        }
        let range_type = draft
            .field_type(range)
            .ok_or_else(|| format!("{range} needs to be a declared range field"))?;
        RecordKeyDefinition {
            kind: RecordKeyKind::HashRange,
            range_type: Some(range_type.clone()),
            allow_absent: false,
            fields: None,
        }
        .range_profile()
        .map_err(|error| format!("{hash} ordered by {range}: {error}"))?;
        if field_keys
            .insert(
                hash.clone(),
                FieldKey {
                    alternate_key: Some(AlternateKeyMark::Ordered(OrderBy {
                        order_by: vec![OrderPart::Field(range.clone())],
                    })),
                    sorted: None,
                },
            )
            .is_some()
        {
            return Err(format!("alternate key on {hash} is repeated"));
        }
    }
    if !ordered.len().is_multiple_of(2) {
        return Err("each --ordered needs a hash field and one order_by field".into());
    }
    draft.proposal(
        RecordKeys {
            primary: RecordKeyDefinition {
                kind: RecordKeyKind::Hash,
                range_type: None,
                allow_absent: false,
                fields: None,
            },
            alternates: BTreeMap::new(),
        },
        &field_keys,
        SuppliesOnWrite {
            primary: PrimarySupply {
                hash_from: id,
                range_from: None,
            },
        },
    )
}
