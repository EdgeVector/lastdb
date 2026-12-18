//! The members of a sent schema declaration that the contract does not have. The declaration
//! types also appear in replies, so they read unknown members tolerantly; the node compares
//! the sent declaration with the parsed one and refuses a member the parse dropped.

/// Refuse a member of the sent `schema` that the parsed declaration does not keep. The
/// parsed declaration serializes back every member it knows; a sent member it drops is
/// unknown, except an empty value (`null`, `false`, `[]`, `{}`) that it leaves out.
pub(in crate::exec) fn known_schema_members(
    body: &[u8],
    schema: &lastdb_api::DatabasesSchema,
) -> Result<(), String> {
    let (Ok(sent), Ok(kept)) = (
        serde_json::from_slice::<serde_json::Value>(body),
        serde_json::to_value(schema),
    ) else {
        return Ok(());
    };
    match sent
        .get("schema")
        .and_then(|sent| unknown_member(sent, &kept, "schema"))
    {
        Some(at) => {
            let name = at.rsplit('.').next().unwrap_or(&at);
            Err(format!("unknown field `{name}` at {at}"))
        }
        None => Ok(()),
    }
}

fn unknown_member(sent: &serde_json::Value, kept: &serde_json::Value, at: &str) -> Option<String> {
    use serde_json::Value;
    match (sent, kept) {
        (Value::Object(sent), Value::Object(kept)) => sent.iter().find_map(|(name, value)| {
            let here = format!("{at}.{name}");
            match kept.get(name) {
                Some(kept) => unknown_member(value, kept, &here),
                None if is_empty(value) => None,
                None => Some(here),
            }
        }),
        (Value::Array(sent), Value::Array(kept)) if sent.len() == kept.len() => sent
            .iter()
            .zip(kept)
            .enumerate()
            .find_map(|(index, (sent, kept))| {
                unknown_member(sent, kept, &format!("{at}[{index}]"))
            }),
        _ => None,
    }
}

fn is_empty(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Null | Value::Bool(false) => true,
        Value::Array(items) => items.is_empty(),
        Value::Object(members) => members.is_empty(),
        _ => false,
    }
}
