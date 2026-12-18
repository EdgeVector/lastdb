//! Print `contracts/snapshots/schema-ids.json`: real definitions, the identity
//! document of each, and its schema id. The Canonical contracts job compares the
//! output with the committed snapshot, so an id that moves fails CI. A deliberate
//! recipe change is a new domain tag, a new `IDENTITY_HASH_ALGO_VERSION` and a new
//! snapshot.
use schema_types::schema_id::{identity_document, schema_id};
use schema_types::DeclarativeSchemaDefinition;
use serde_json::{json, Value};

fn examples() -> Vec<(&'static str, Value)> {
    let hash = json!({"primary": {"kind": "hash"}});
    let note = json!({
        "name": "notes/Note", "schema_type": "Hash", "record_keys": hash,
        "fields": ["id", "title", "body"],
        "field_types": {"id": "String", "title": "String", "body": "String"},
    });
    let mut described = note.clone();
    described["descriptive_name"] = json!("A note, renamed");
    described["purpose_statement"] = json!("Wording beside the id");
    described["field_descriptions"] = json!({"title": "The title, reworded"});
    described["field_keys"] = json!({"title": {"alternate_key": true}});
    let mut wider = note.clone();
    wider["fields"] = json!(["id", "title", "body", "tag"]);
    wider["field_types"]["tag"] = json!("String");
    vec![
        ("hash key, string fields", note),
        (
            "the same schema with other display text, descriptions and a field mark: the same id",
            described,
        ),
        ("the same schema with one more field: another id", wider),
        (
            "hash_range key with a DateTime range",
            json!({
                "name": "notes/Event", "schema_type": "HashRange",
                "record_keys": {"primary": {"kind": "hash_range", "range_type": "DateTime"}},
                "fields": ["id", "at", "done"],
                "field_types": {"id": "String", "at": "DateTime", "done": "Boolean"},
            }),
        ),
        (
            "hash_range key with a String range",
            json!({
                "name": "log/Entry", "schema_type": "HashRange",
                "record_keys": {"primary": {"kind": "hash_range", "range_type": "String"}},
                "fields": ["seq", "text"],
                "field_types": {"seq": "Integer", "text": "String"},
            }),
        ),
        (
            "records carry a file",
            json!({
                "name": "media/Photo", "schema_type": "Hash", "record_keys": hash, "file_required": true,
                "fields": ["id", "caption"],
                "field_types": {"id": "String", "caption": "String"},
            }),
        ),
        (
            "Array and Map fields",
            json!({
                "name": "crm/Contact", "schema_type": "Hash", "record_keys": hash,
                "fields": ["id", "emails", "meta"],
                "field_types": {"id": "String", "emails": {"Array": "String"}, "meta": {"Map": "String"}},
            }),
        ),
        (
            "an Object field",
            json!({
                "name": "crm/Address", "schema_type": "Hash", "record_keys": hash,
                "fields": ["id", "address"],
                "field_types": {"id": "String", "address": {"Object": {"city": "String", "zip": "String"}}},
            }),
        ),
        (
            "scalar types and OneOf",
            json!({
                "name": "tasks/Task", "schema_type": "Hash", "record_keys": hash,
                "fields": ["id", "due", "count", "score", "total", "raw", "day"],
                "field_types": {"id": "String", "due": {"OneOf": ["DateTime", "Null"]}, "count": "Integer",
                                "score": "Float", "total": "Number", "raw": "Any", "day": "Date"},
            }),
        ),
    ]
}

fn main() {
    let mut out = Vec::new();
    for (label, definition) in examples() {
        let schema: DeclarativeSchemaDefinition =
            serde_json::from_value(definition.clone()).expect("an example definition decodes");
        let keys = schema
            .record_keys
            .as_ref()
            .expect("an example has record keys");
        let document = identity_document(&schema, keys);
        let id = schema_id(&document);
        out.push(json!({"label": label, "definition": definition, "document": document, "id": id}));
    }
    let snapshot = json!({
        "recipe": {
            "domain": String::from_utf8_lossy(disk_format::crypto::SCHEMA_ID_DOMAIN),
            "identity_hash_algo_version": schema_types::IDENTITY_HASH_ALGO_VERSION,
        },
        "examples": out,
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&snapshot).expect("the snapshot serializes")
    );
}
