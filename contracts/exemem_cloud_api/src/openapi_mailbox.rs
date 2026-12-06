//! OpenAPI paths for the encrypted mailbox upload and its public reads.

use serde_json::{json, Map, Value};

use crate::auth::PAID_ACCOUNT_REQUIRED_CODE;
use crate::mailbox::{
    DELIVER_DEV_READ_URL, DELIVER_PROD_READ_URL, MAILBOX_DEV_HOST, MAILBOX_DEV_READ_URL,
    MAILBOX_PROD_HOST, MAILBOX_PROD_READ_URL, MAILBOX_UPLOAD_PATH, MAX_DELIVER_UPLOAD_BYTES,
    MAX_MAILBOX_UPLOAD_BYTES, PRESIGN_TTL_SECONDS, QUOTA_BYTES_FIELD, RATE_LIMITED_CODE,
};

pub(super) fn add_mailbox_paths(map: &mut Map<String, Value>) {
    map.insert(MAILBOX_UPLOAD_PATH.to_owned(), upload_path());
    map.insert(
        "/m/{address}".to_owned(),
        public_read("Mailbox", MAILBOX_DEV_READ_URL, MAILBOX_PROD_READ_URL),
    );
    map.insert(
        "/d/{address}".to_owned(),
        public_read("deliver", DELIVER_DEV_READ_URL, DELIVER_PROD_READ_URL),
    );
}

fn upload_path() -> Value {
    json!({
        "post": {
            "summary": "Presign one mailbox or deliver upload",
            "description": format!(
                "Contract only; no handler is deployed by this change. An authenticated account that is currently paid receives one presigned R2 PUT for the object key of `kind` and `address`. The URL is valid for {PRESIGN_TTL_SECONDS} seconds and is bound to `size` and `sha256`. Optional `content_md5`, when present, is standard base64 of the 16-byte MD5; the server signs it as the Content-MD5 header so R2 rejects a mismatched body with HTTP 400 BadDigest. SHA-256 remains the content address and the end-to-end check. Mailbox objects are at most {MAX_MAILBOX_UPLOAD_BYTES} bytes and use key `m/<address>`. A deliver object is at most {MAX_DELIVER_UPLOAD_BYTES} bytes and uses key `d/<address>`. A new upload to the same address overwrites the object. Over quota answers HTTP 429 `{RATE_LIMITED_CODE}` with field `{QUOTA_BYTES_FIELD}`. Public reads are {MAILBOX_DEV_READ_URL} and {MAILBOX_PROD_READ_URL} (DEV and PROD), and {DELIVER_DEV_READ_URL} and {DELIVER_PROD_READ_URL}."
            ),
            "x-exemem-status": "contract-only",
            "security": [{ "bearerAuth": [] }],
            "requestBody": {
                "required": true,
                "content": { "application/json": { "schema": schema_ref("MailboxUploadRequest") } }
            },
            "responses": {
                "200": {
                    "description": "Presigned PUT for that one key",
                    "content": { "application/json": { "schema": schema_ref("MailboxUploadResponse") } }
                },
                "400": error("invalid address, sha256, content_md5, size, or kind"),
                "401": error("unauthorized credentials"),
                "403": error(&format!("currently paid account required ({PAID_ACCOUNT_REQUIRED_CODE})")),
                "413": error("size exceeds the kind cap (mailbox 64 KiB, deliver 10 MiB)"),
                "429": error(&format!("{RATE_LIMITED_CODE} with field {QUOTA_BYTES_FIELD}, or the account rate limit"))
            }
        }
    })
}

fn public_read(kind: &str, dev_url: &str, prod_url: &str) -> Value {
    json!({
        "get": {
            "servers": [
                {
                    "url": format!("https://{MAILBOX_DEV_HOST}"),
                    "description": "DEV public object host. Reads need no account. Listing is not a route."
                },
                {
                    "url": format!("https://{MAILBOX_PROD_HOST}"),
                    "description": "PROD public object host. Reads need no account. Listing is not a route."
                }
            ],
            "summary": format!("Public GET of one {kind} object"),
            "description": format!("{dev_url} (DEV) and {prod_url} (PROD). Missing and empty are both 404. No account and no listing."),
            "parameters": [{
                "name": "address",
                "in": "path",
                "required": true,
                "description": "64 lowercase hex SHA-256 address",
                "schema": { "type": "string", "pattern": "^[0-9a-f]{64}$" }
            }],
            "responses": {
                "200": {
                    "description": "Sealed object bytes",
                    "content": { "application/octet-stream": { "schema": { "type": "string", "format": "binary" } } }
                },
                "404": { "description": "No object at this address" }
            }
        }
    })
}

fn schema_ref(name: &str) -> Value {
    json!({ "$ref": format!("#/components/schemas/{name}") })
}

fn error(description: &str) -> Value {
    json!({
        "description": description,
        "content": { "application/json": { "schema": schema_ref("CloudApiError") } }
    })
}
