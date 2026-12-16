//! The SDK model of the two OpenAPI documents: the operations, their headers, list limits, item
//! retry and actions, the error codes, the retry policy and the socket rule.
//!
//! This is the Rust twin of `scripts/ci/sdk_model.py`, which the TypeScript generator reads.
//! Both derive every method name from the same `operationId`s with the same word split, so the
//! two clients have the same methods.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

pub const REF_PREFIX: &str = "#/components/schemas/";
pub const HEADER_SOURCES: [&str; 4] = ["client_name", "app_id", "process_id", "caller"];
const SOCKET_KEYS: [&str; 6] = [
    "path_env",
    "home_env",
    "default_home",
    "owner_socket",
    "app_socket",
    "app_env",
];
const RETRY_KEYS: [&str; 4] = ["attempts", "first_delay_ms", "max_wait_secs", "timeout_ms"];
const METHODS: [&str; 2] = ["get", "post"];

pub type Fallible<T> = Result<T, String>;

pub fn fail<T>(location: &str, message: &str) -> Fallible<T> {
    Err(format!("{location}: {message}"))
}

pub struct Header {
    pub name: String,
    pub required: bool,
    pub source: String,
    /// The `CallOptions` field of a caller header (`idempotency_key`).
    pub option: Option<String>,
}

pub struct Query {
    pub name: String,
    pub required: bool,
    pub is_string: bool,
}

#[derive(PartialEq, Eq)]
pub enum Body {
    Json,
    OptionalJson,
    Query,
    None,
}

pub struct Batch {
    pub field: String,
    pub reply_field: String,
    pub limit: u64,
    /// A longer list is sent in parts (true) or refused before anything is sent (false).
    pub split: bool,
    pub sum_field: Option<String>,
    pub status: String,
    pub schema: String,
}

pub struct Action {
    pub action: String,
    pub request: String,
    pub reply: String,
    pub rust_name: String,
}

pub struct Operation {
    pub owner_only: bool,
    pub id: String,
    pub rust_name: String,
    pub const_name: String,
    pub method: String,
    pub path: String,
    pub summary: String,
    pub body: Body,
    pub request: Option<String>,
    pub rust_request: Option<String>,
    pub query: Vec<Query>,
    pub reply: String,
    /// Success status to reply schema, in status order.
    pub responses: BTreeMap<String, String>,
    pub errors: Vec<String>,
    pub headers: Vec<Header>,
    pub path_params: Vec<String>,
    pub batch: Option<Batch>,
    /// `x-lastdb-item-retry`: a failed item of the batch list is sent again on its own.
    pub item_retry: bool,
    pub actions: Vec<Action>,
}

pub struct Model {
    pub app_api_version: u64,
    pub owner_version: u64,
    pub socket: Vec<(&'static str, String)>,
    pub codes: Vec<String>,
    pub retryable: Vec<String>,
    pub retry: [u64; 4],
    pub schemas: Map<String, Value>,
    pub operations: Vec<Operation>,
    /// Caller headers as (header name, option name), first use first.
    pub caller_headers: Vec<(String, String)>,
}

/// Split camelCase, PascalCase, snake_case and kebab-case into lowercase words.
pub fn words(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut spaced = String::with_capacity(text.len() + 8);
    for (index, &c) in chars.iter().enumerate() {
        if index > 0 && c.is_ascii_uppercase() {
            let prev = chars[index - 1];
            let next_lower = chars.get(index + 1).is_some_and(char::is_ascii_lowercase);
            let after_word = prev.is_ascii_lowercase() || prev.is_ascii_digit();
            if after_word || (prev.is_ascii_uppercase() && next_lower) {
                spaced.push(' ');
            }
        }
        spaced.push(c);
    }
    spaced
        .split(|c: char| c.is_whitespace() || c == '_' || c == '-')
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
        .collect()
}

pub fn pascal(text: &str) -> String {
    words(text)
        .iter()
        .map(|word| {
            let mut chars = word.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect::<String>()
            })
        })
        .collect()
}

pub fn snake(text: &str) -> String {
    words(text).join("_")
}

pub fn is_ident(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub fn ref_name(reference: Option<&Value>, location: &str) -> Fallible<String> {
    let Some(name) = reference
        .and_then(Value::as_str)
        .and_then(|text| text.strip_prefix(REF_PREFIX))
    else {
        return fail(location, &format!("not a component $ref: {reference:?}"));
    };
    if !is_ident(name) {
        return fail(
            location,
            &format!("schema name {name:?} is not an identifier"),
        );
    }
    Ok(name.to_owned())
}

pub fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

pub fn header_option(name: &str) -> Fallible<String> {
    let lower = name.to_ascii_lowercase();
    let rest = if lower.starts_with("x-lastdb-") {
        &name["x-lastdb-".len()..]
    } else {
        name
    };
    let parts = words(rest);
    if parts.is_empty() {
        return fail(name, "header has no option name");
    }
    Ok(parts.join("_"))
}

/// The `{name}` parameters of a path template, in order.
pub fn template_params(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = path;
    while let Some(start) = rest.find('{') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('}') else { break };
        let name = &after[..end];
        if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphabetic() || c == '_') {
            out.push(name.to_owned());
        }
        rest = &after[end + 1..];
    }
    out
}

fn merged_schemas(app: &Value, owner: &Value) -> Fallible<Map<String, Value>> {
    let mut merged = Map::new();
    for (doc, label) in [(app, "app"), (owner, "owner")] {
        let Some(schemas) = doc
            .pointer("/components/schemas")
            .and_then(Value::as_object)
        else {
            return fail(label, "components.schemas missing");
        };
        if schemas.is_empty() {
            return fail(label, "components.schemas missing");
        }
        for (name, schema) in schemas {
            if merged.get(name).is_some_and(|seen| seen != schema) {
                return fail(
                    name,
                    "the app and owner documents define this schema differently",
                );
            }
            merged.insert(name.clone(), schema.clone());
        }
    }
    Ok(merged)
}

fn socket_rule(app: &Value, owner: &Value) -> Fallible<Vec<(&'static str, String)>> {
    let rule = app.get("x-lastdb-socket");
    if rule != owner.get("x-lastdb-socket") {
        return fail("x-lastdb-socket", "the app and owner documents differ");
    }
    let mut out = Vec::new();
    for key in SOCKET_KEYS {
        let value = rule.and_then(|rule| text(rule, key));
        let Some(value) = value.filter(|value| !value.is_empty()) else {
            return fail("x-lastdb-socket", &format!("needs the string field {key}"));
        };
        out.push((key, value.to_owned()));
    }
    Ok(out)
}

pub fn strings(value: Option<&Value>) -> Option<Vec<String>> {
    value?
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_owned))
        .collect()
}

fn error_model(model: &mut Model) -> Fallible<()> {
    let code = model.schemas.get("ErrorCode").cloned().unwrap_or_default();
    let Some(codes) = strings(code.get("enum")) else {
        return fail("ErrorCode", "missing string enum");
    };
    let retryable = strings(code.get("x-lastdb-retryable"))
        .filter(|list| list.iter().all(|c| codes.contains(c)));
    let Some(retryable) = retryable else {
        return fail(
            "ErrorCode",
            "x-lastdb-retryable must list codes of the enum",
        );
    };
    for (slot, key) in model.retry.iter_mut().zip(RETRY_KEYS) {
        let Some(number) = code
            .pointer(&format!("/x-lastdb-retry/{key}"))
            .and_then(Value::as_u64)
        else {
            return fail(
                "ErrorCode",
                &format!("x-lastdb-retry needs the integer {key}"),
            );
        };
        *slot = number;
    }
    model.codes = codes;
    model.retryable = retryable;
    Ok(())
}

fn version(doc: &Value) -> Option<u64> {
    match doc.pointer("/info/version")? {
        Value::String(text) if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) => {
            text.parse().ok()
        }
        Value::Number(number) => number.as_u64(),
        _ => None,
    }
}

/// The whole SDK model of the two documents.
pub fn build(app: &Value, owner: &Value) -> Fallible<Model> {
    let app_api_version = app
        .get("x-lastdb-app-api-version")
        .and_then(Value::as_u64)
        .ok_or("x-lastdb-app-api-version: missing or not an integer")?;
    if version(app) != Some(app_api_version) {
        return Err(
            "info.version: the app document must carry x-lastdb-app-api-version as its decimal version"
                .into(),
        );
    }
    let owner_version = version(owner).ok_or("missing numeric owner API version")?;
    let mut model = Model {
        owner_version,
        app_api_version,
        socket: socket_rule(app, owner)?,
        codes: Vec::new(),
        retryable: Vec::new(),
        retry: [0; 4],
        schemas: merged_schemas(app, owner)?,
        operations: Vec::new(),
        caller_headers: Vec::new(),
    };
    error_model(&mut model)?;
    for (doc, owner_only) in [(app, false), (owner, true)] {
        let Some(paths) = doc.get("paths").and_then(Value::as_object) else {
            continue;
        };
        for (path, item) in paths {
            for method in METHODS {
                if let Some(op) = item.get(method) {
                    let operation =
                        crate::operation::operation(method, path, op, &model.schemas, owner_only)?;
                    model.operations.push(operation);
                }
            }
        }
    }
    let mut seen = BTreeSet::new();
    for op in &model.operations {
        let names = std::iter::once(&op.rust_name).chain(op.actions.iter().map(|a| &a.rust_name));
        for name in names {
            if !seen.insert(name.clone()) {
                return fail(name, &format!("two methods have this name ({})", op.id));
            }
        }
    }
    for op in &model.operations {
        for header in &op.headers {
            if let Some(option) = &header.option {
                if !model
                    .caller_headers
                    .iter()
                    .any(|(name, _)| *name == header.name)
                {
                    model
                        .caller_headers
                        .push((header.name.clone(), option.clone()));
                }
            }
        }
    }
    Ok(model)
}

pub fn properties<'a>(
    schemas: &'a Map<String, Value>,
    name: &str,
) -> Option<&'a Map<String, Value>> {
    schemas.get(name)?.get("properties")?.as_object()
}

pub fn is_list(schemas: &Map<String, Value>, name: &str, field: &str) -> bool {
    properties(schemas, name)
        .and_then(|props| props.get(field))
        .and_then(|prop| text(prop, "type"))
        == Some("array")
}
