//! OpenAPI paths for the encrypted mailbox upload and its public reads.

use serde_json::{json, Map, Value};

use crate::auth::PAID_ACCOUNT_REQUIRED_CODE;
use crate::mailbox::{
    ALREADY_EXISTS_CODE, DELIVER_DEV_READ_URL, DELIVER_PROD_READ_URL, MAILBOX_DEV_HOST,
    MAILBOX_DEV_READ_URL, MAILBOX_INVITE_UPLOAD_PATH, MAILBOX_PROD_HOST, MAILBOX_PROD_READ_URL,
    MAILBOX_UPLOAD_PATH, MAILBOX_VOUCHER_PATH, MAX_DELIVER_UPLOAD_BYTES, MAX_MAILBOX_UPLOAD_BYTES,
    MAX_VOUCHER_LIFETIME_MS, PRESIGN_TTL_SECONDS, QUOTA_BYTES_FIELD, RATE_LIMITED_CODE,
};

pub(super) fn add_mailbox_paths(map: &mut Map<String, Value>) {
    map.insert(MAILBOX_UPLOAD_PATH.to_owned(), upload_path());
    map.insert(MAILBOX_VOUCHER_PATH.to_owned(), voucher_path());
    map.insert(MAILBOX_INVITE_UPLOAD_PATH.to_owned(), invite_upload_path());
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
                "Contract only; no handler is deployed by this change. An authenticated account that is currently paid receives one presigned R2 PUT for the object key of `kind` and `address`. The URL is valid for {PRESIGN_TTL_SECONDS} seconds and is bound to `size` and `sha256`. Mailbox objects are at most {MAX_MAILBOX_UPLOAD_BYTES} bytes, use key `m/<address>`, and are write-once: any upload to an `m/<address>` that already has a charge record is rejected with HTTP 409 `{ALREADY_EXISTS_CODE}`, enforced by a conditional DynamoDB charge-record create and R2 `If-None-Match: *`. Deliver objects are at most {MAX_DELIVER_UPLOAD_BYTES} bytes, use key `d/<address>`, and while live are bound to their creating `user_hash`: same-account uploads overwrite the object and restart its lifecycle, while a cross-account overwrite is rejected with HTTP 403. Over quota answers HTTP 429 `{RATE_LIMITED_CODE}` with field `{QUOTA_BYTES_FIELD}`. Public reads are {MAILBOX_DEV_READ_URL} and {MAILBOX_PROD_READ_URL} (DEV and PROD), and {DELIVER_DEV_READ_URL} and {DELIVER_PROD_READ_URL}."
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
                "400": error("invalid address, sha256, size, or kind"),
                "401": error("unauthorized credentials"),
                "403": error(&format!("currently paid account required ({PAID_ACCOUNT_REQUIRED_CODE}), or live d/<address> belongs to another account")),
                "409": error(&format!("{ALREADY_EXISTS_CODE}: m/<address> is write-once and already has a charge record")),
                "413": error("size exceeds the kind cap (mailbox 64 KiB, deliver 10 MiB)"),
                "429": error(&format!("{RATE_LIMITED_CODE} with field {QUOTA_BYTES_FIELD}, or the account rate limit"))
            }
        }
    })
}

fn voucher_path() -> Value {
    json!({
        "post": {
            "summary": "Register one invite upload voucher",
            "description": format!(
                "Contract only. An authenticated account that is currently paid registers the hash of a 32-byte voucher bound exclusively to one invite request address (`m/<address>`). ExeMem stores the hash and bound address, not the raw voucher. The end is at most {MAX_VOUCHER_LIFETIME_MS} milliseconds after the request. Single use: the matching invite upload burns the hash for that bound `m/<address>` only."
            ),
            "x-exemem-status": "contract-only",
            "security": [{ "bearerAuth": [] }],
            "requestBody": {
                "required": true,
                "content": { "application/json": { "schema": schema_ref("MailboxVoucherRequest") } }
            },
            "responses": {
                "200": {
                    "description": "Stored voucher hash, bound address, and end time",
                    "content": { "application/json": { "schema": schema_ref("MailboxVoucherResponse") } }
                },
                "400": error("invalid voucher_hash, address, or ends_at_ms"),
                "401": error("unauthorized credentials"),
                "403": error(&format!("currently paid account required ({PAID_ACCOUNT_REQUIRED_CODE})")),
                "429": error(&format!("{RATE_LIMITED_CODE} with field {QUOTA_BYTES_FIELD}, or the account rate limit"))
            }
        }
    })
}

fn invite_upload_path() -> Value {
    json!({
        "post": {
            "summary": "Presign one invite request upload",
            "description": format!(
                "Contract only. No account. The caller presents the raw voucher and request address. ExeMem hashes the voucher, verifies that the stored hash is unused, unexpired, and bound to `address`, atomically burns it and creates the write-once charge record for `m/<address>`, and returns one presigned PUT for `m/<address>` with `If-None-Match: *`, at most {MAX_MAILBOX_UPLOAD_BYTES} bytes, bound to `size` and `sha256`, valid for {PRESIGN_TTL_SECONDS} seconds. A later upload with the same voucher is rejected, and an existing charge record at `m/<address>` answers HTTP 409 `{ALREADY_EXISTS_CODE}`."
            ),
            "x-exemem-status": "contract-only",
            "requestBody": {
                "required": true,
                "content": { "application/json": { "schema": schema_ref("MailboxInviteUploadRequest") } }
            },
            "responses": {
                "200": {
                    "description": "Presigned PUT for that one mailbox key",
                    "content": { "application/json": { "schema": schema_ref("MailboxUploadResponse") } }
                },
                "400": error("invalid voucher, address, sha256, or size"),
                "403": error("unknown, expired, already used, or wrong-address voucher"),
                "409": error(&format!("{ALREADY_EXISTS_CODE}: m/<address> is write-once and already has a charge record")),
                "413": error("size exceeds 64 KiB"),
                "429": error(&format!("{RATE_LIMITED_CODE}: per-IP rate limit or registering account {QUOTA_BYTES_FIELD}"))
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
            "x-exemem-status": "contract-only",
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
