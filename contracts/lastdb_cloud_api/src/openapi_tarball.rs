//! OpenAPI path entry for `POST /v1/apps/{app_id}/tarballs`.

use serde_json::{json, Map, Value};

use crate::registry::REGISTRY_APP_TARBALLS_PATH_TEMPLATE;

pub(super) fn add_tarball_path(map: &mut Map<String, Value>, bearer: &Value) {
    map.insert(
        REGISTRY_APP_TARBALLS_PATH_TEMPLATE.to_owned(),
        json!({
            "post": {
                "summary": "Upload a publisher-signed immutable source tarball for an app commit",
                "security": bearer,
                "parameters": [{
                    "name": "app_id",
                    "in": "path",
                    "required": true,
                    "description": "Lowercase app identifier",
                    "schema": { "type": "string" }
                }],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/UploadTarballRequest" }
                        }
                    }
                },
                "responses": {
                    "200": {
                        "description": "Tarball uploaded",
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/UploadTarballResponse" }
                            }
                        }
                    },
                    "401": {
                        "description": "Rejected developer API key",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CloudApiError" } } }
                    },
                    "403": {
                        "description": "Paid subscription required or scope mismatch",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CloudApiError" } } }
                    },
                    "409": {
                        "description": "Stale publisher key or conflicting tarball digest",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CloudApiError" } } }
                    },
                    "413": {
                        "description": "Tarball exceeds 5 MiB limit or archive limits",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CloudApiError" } } }
                    }
                }
            }
        }),
    );
}
