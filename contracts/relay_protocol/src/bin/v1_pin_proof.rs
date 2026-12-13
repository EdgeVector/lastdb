//! Prove that relay protocol 1 is still what it was when protocol 2 began. Invoked from the
//! contracts CI job.
//!
//! `contracts/relay_protocol/v1/lastdb-cloud-relay-v1.openapi.json` is the document of protocol 1
//! as it was then. This builds the document of `relay_protocol::v1` and requires the two to be
//! equal: every path, header, request, answer and schema. Only `description` texts are left
//! out, as the contract version gate leaves them out. Protocol 1 does not change: a difference
//! here is repaired in the code, never in the committed document. The document, this proof and
//! the `v1` modules are deleted together when no released LastDB speaks protocol 1.

use serde_json::Value;

const PINNED: &str = include_str!("../../v1/lastdb-cloud-relay-v1.openapi.json");

/// `value` without its `description` texts.
fn shape(value: Value) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .filter(|(name, field)| !(name == "description" && field.is_string()))
                .map(|(name, field)| (name, shape(field)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(shape).collect()),
        other => other,
    }
}

/// The places where two shapes differ, at most `limit` of them.
fn differences(at: &str, pinned: &Value, built: &Value, found: &mut Vec<String>, limit: usize) {
    if found.len() >= limit || pinned == built {
        return;
    }
    match (pinned, built) {
        (Value::Object(pinned), Value::Object(built)) => {
            for (name, field) in pinned {
                match built.get(name) {
                    Some(other) => {
                        differences(&format!("{at}/{name}"), field, other, found, limit);
                    }
                    None => found.push(format!("{at}/{name}: gone")),
                }
            }
            for name in built.keys().filter(|name| !pinned.contains_key(*name)) {
                found.push(format!("{at}/{name}: new"));
            }
        }
        (Value::Array(pinned), Value::Array(built)) if pinned.len() == built.len() => {
            for (index, (field, other)) in pinned.iter().zip(built).enumerate() {
                differences(&format!("{at}/{index}"), field, other, found, limit);
            }
        }
        _ => found.push(format!("{at}: {pinned} became {built}")),
    }
}

fn main() {
    let pinned: Value = serde_json::from_str(PINNED).expect("the pinned document parses");
    let (pinned, built) = (shape(pinned), shape(relay_protocol::v1::document()));
    let mut found = Vec::new();
    differences("", &pinned, &built, &mut found, 40);
    if !found.is_empty() {
        for difference in &found {
            eprintln!("relay protocol 1 changed: {difference}");
        }
        eprintln!(
            "relay protocol 1 is frozen. Undo the change, or give protocol 1 its own copy of the type in relay_protocol::v1 / mutation_log::v1."
        );
        std::process::exit(1);
    }
    let paths = pinned
        .get("paths")
        .and_then(Value::as_object)
        .map_or(0, serde_json::Map::len);
    let schemas = pinned
        .pointer("/components/schemas")
        .and_then(Value::as_object)
        .map_or(0, serde_json::Map::len);
    assert!(paths > 0 && schemas > 0, "the pinned document is empty");
    println!(
        "relay v1 pin proof: protocol 1 still has its {paths} paths and {schemas} schemas, unchanged"
    );
}
