//! Shared OpenAPI helpers for LastDB contract crates.
//!
//! One normalizer turns schemars output into the component-schema shape every
//! snapshot uses: `$ref` rewrite, strip `$schema`/`format`/`default`, optional
//! `anyOf`→`oneOf` (unless `x-lastdb-keep-any-of`), and optional `$ref` sibling
//! cleanup. Emitters still build their own document shells and route prose.

use serde_json::{json, Map, Value};

/// Vendor key that keeps an `anyOf` union instead of converting it to `oneOf`.
/// The key itself is removed during normalization.
pub const KEEP_ANY_OF: &str = "x-lastdb-keep-any-of";

/// Options for [`normalize_schemas`] / [`normalize_schema`].
#[derive(Clone, Debug)]
pub struct NormalizeOptions<'a> {
    /// Convert every `anyOf` to `oneOf` unless [`KEEP_ANY_OF`] is set.
    pub any_of_to_one_of: bool,
    /// Strip `format` and `default` keys.
    pub strip_format_default: bool,
    /// Beside `$ref`, retain only `$ref`, `description`, `title`, and `x-*`.
    pub strip_ref_siblings: bool,
    /// Rename schemars definition names after collection (source → alias).
    pub rename: &'a [(&'a str, &'a str)],
}

impl Default for NormalizeOptions<'static> {
    fn default() -> Self {
        Self {
            any_of_to_one_of: true,
            strip_format_default: true,
            strip_ref_siblings: true,
            rename: &[],
        }
    }
}

impl NormalizeOptions<'static> {
    /// LastDB app/owner API normalizer: full anyOf→oneOf and `$ref` sibling purge.
    #[must_use]
    pub const fn lastdb_api() -> Self {
        Self {
            any_of_to_one_of: true,
            strip_format_default: true,
            strip_ref_siblings: true,
            rename: &[],
        }
    }

    /// Same normalizer as [`Self::lastdb_api`], for the relay OpenAPI document.
    #[must_use]
    pub const fn relay() -> Self {
        Self::lastdb_api()
    }
}

impl<'a> NormalizeOptions<'a> {
    /// Cloud API: the shared normalizer plus registry list schema renames.
    #[must_use]
    pub const fn cloud(rename: &'a [(&'a str, &'a str)]) -> Self {
        Self {
            any_of_to_one_of: true,
            strip_format_default: true,
            strip_ref_siblings: true,
            rename,
        }
    }
}

/// `#/components/schemas/{name}` reference object.
#[must_use]
pub fn schema_ref(name: &str) -> Value {
    json!({ "$ref": format!("#/components/schemas/{name}") })
}

/// Merge one HTTP operation under `paths[path][method]`.
pub fn insert_operation(
    paths: &mut Map<String, Value>,
    path: &str,
    method: &str,
    operation: Value,
) {
    let item = paths
        .entry(path.to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(item) = item {
        item.insert(method.to_owned(), operation);
    }
}

/// Normalize every component schema with `opts`, applying renames first.
#[must_use]
pub fn normalize_schemas(
    mut raw: Map<String, Value>,
    opts: &NormalizeOptions<'_>,
) -> Map<String, Value> {
    for &(source, target) in opts.rename {
        if let Some(schema) = raw.remove(source) {
            raw.insert(target.to_owned(), schema);
        }
    }
    for schema in raw.values_mut() {
        normalize_schema(schema, opts);
    }
    raw
}

/// Normalize one schema value in place.
pub fn normalize_schema(value: &mut Value, opts: &NormalizeOptions<'_>) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    if opts.strip_format_default {
        obj.remove("format");
        obj.remove("default");
    }
    if opts.any_of_to_one_of {
        let keep_any_of = obj.remove(KEEP_ANY_OF).is_some();
        if !keep_any_of {
            if let Some(branches) = obj.remove("anyOf") {
                obj.insert("oneOf".to_owned(), branches);
            }
        }
    }
    if let Some(Value::String(target)) = obj.get_mut("$ref") {
        for prefix in ["#/$defs/", "#/definitions/"] {
            if let Some(name) = target.strip_prefix(prefix) {
                let name = opts
                    .rename
                    .iter()
                    .find(|(source, _)| *source == name)
                    .map_or(name, |(_, alias)| *alias);
                *target = format!("#/components/schemas/{name}");
                break;
            }
        }
        if opts.strip_ref_siblings {
            obj.retain(|key, _| {
                matches!(key.as_str(), "$ref" | "description" | "title") || key.starts_with("x-")
            });
        }
        return;
    }
    for key in ["properties", "$defs", "definitions"] {
        if let Some(Value::Object(map)) = obj.get_mut(key) {
            for child in map.values_mut() {
                normalize_schema(child, opts);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = obj.get_mut(key) {
            normalize_schema(child, opts);
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(Value::Array(branches)) = obj.get_mut(key) {
            for branch in branches {
                normalize_schema(branch, opts);
            }
        }
    }
}
