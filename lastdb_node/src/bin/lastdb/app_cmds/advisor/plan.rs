use schema_types::{
    expand_manifest_schema,
    field_keys::{AlternateKeyMark, FieldKey, OrderBy, OrderPart},
    record_keys::{RecordKeyDefinition, RecordKeyKind, RecordKeys},
    DeclarativeSchemaDefinition, DeclarativeSchemaType, FieldValueType,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

pub(crate) struct Draft {
    input: Map<String, Value>,
    pub(crate) definition: DeclarativeSchemaDefinition,
}

impl Draft {
    pub(crate) fn parse(draft: &Value) -> Result<Self, String> {
        let mut prepared = draft.clone();
        if let Some(object) = prepared.as_object_mut() {
            object.remove("retention");
        }
        // Same expansion as `review` / publish: object `fields` become names
        // plus `field_types` so plan/recommend accept the scaffold format.
        expand_manifest_schema(&mut prepared)?;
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
        input.entry("schema_type").or_insert(json!("Hash"));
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

    pub(crate) fn proposal(
        &self,
        keys: RecordKeys,
        field_keys: &BTreeMap<String, FieldKey>,
        mapping: &Value,
    ) -> Result<Value, String> {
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

        let mut declaration = self.input.clone();
        declaration.insert("schema_type".into(), json!(candidate.schema_type));
        declaration.insert(
            "record_keys".into(),
            json!({
                "primary": candidate.record_keys.as_ref().map(|keys| &keys.primary),
                "alternates": {},
            }),
        );
        if field_keys.is_empty() {
            declaration.remove("field_keys");
        } else {
            declaration.insert("field_keys".into(), json!(field_keys));
        }
        Ok(json!({
            "declaration": declaration,
            "app_supplies_on_write": mapping,
        }))
    }
}

/// Plan a Hash primary on `id` and mark each `--ordered HASH RANGE` pair as
/// `field_keys[HASH].alternate_key.order_by = [RANGE]`.
pub(crate) fn schema(draft: &Value, id: &str, ordered: &[String]) -> Result<Value, String> {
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
        &json!({
            "primary": { "hash_from": id },
        }),
    )
}
