//! Normalize schemars output through the shared [`openapi_emit`] normalizer.

use openapi_emit::{normalize_schemas, NormalizeOptions};
use serde_json::{Map, Value};

/// Normalize all component schemas.
pub(super) fn schemas(raw: Map<String, Value>) -> Map<String, Value> {
    normalize_schemas(raw, &NormalizeOptions::cloud(&[]))
}
