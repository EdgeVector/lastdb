//! OpenAPI paths for the encrypted mailbox upload and its public reads.

use serde_json::{json, Map, Value};

use crate::auth::PAID_ACCOUNT_REQUIRED_CODE;
use crate::mailbox::{
    ALREADY_EXISTS_CODE, MAILBOX_INVITE_UPLOAD_PATH, MAILBOX_UPLOAD_PATH, MAILBOX_VOUCHER_PATH,
    MAX_DELIVER_UPLOAD_BYTES, MAX_MAILBOX_UPLOAD_BYTES, MAX_VOUCHER_LIFETIME_MS,
    PRESIGN_TTL_SECONDS, QUOTA_BYTES_FIELD, RATE_LIMITED_CODE,
};

pub(super) fn add_mailbox_paths(map: &mut Map<String, Value>) {
    map.insert(MAILBOX_UPLOAD_PATH.to_owned(), upload_path());
    map.insert(MAILBOX_VOUCHER_PATH.to_owned(), voucher_path());
    map.insert(MAILBOX_INVITE_UPLOAD_PATH.to_owned(), invite_upload_path());
    map.insert("/m/{address}".to_owned(), public_read("mailbox", "m"));
    map.insert("/d/{address}".to_owned(), public_read("deliver", "d"));
}

fn upload_path() -> Value {
    json!({
        "post": {
            "summary": "Presign one mailbox or deliver upload",
            "description": format!(
                "Contract only; no handler is deployed by this change. An authenticated account that is currently paid receives one presigned HTTPS PUT for the object key of `kind` and `address`. The URL is valid for {PRESIGN_TTL_SECONDS} seconds and is bound to `size` and `sha256`. Mailbox objects are at most {MAX_MAILBOX_UPLOAD_BYTES} bytes, use key `m/<address>`, and are write-once: any upload to an `m/<address>` that already exists is rejected atomically with HTTP 409 `{ALREADY_EXISTS_CODE}`, and presigned `m/` PUTs enforce `If-None-Match: *`. A deliver object is at most {MAX_DELIVER_UPLOAD_BYTES} bytes, uses key `d/<address>`, and while live is bound to its creating account: same-account uploads overwrite the object and restart its retention window, while a cross-account overwrite is rejected with HTTP 403. Over quota answers HTTP 429 `{RATE_LIMITED_CODE}` with field `{QUOTA_BYTES_FIELD}`. Public reads use GET /m/{{address}} and GET /d/{{address}} against the environment's `mailbox_origin` (`lastdb_node/environments.json` and runtime DEV config)."
            ),
            "x-lastdb-cloud-status": "contract-only",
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
                "409": error(&format!("{ALREADY_EXISTS_CODE}: m/<address> is write-once and already exists")),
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
                "Contract only. An authenticated account that is currently paid registers the hash of a 32-byte voucher bound exclusively to one invite request address (`m/<address>`). LastDB Cloud stores the hash and bound address, not the raw voucher. The end is at most {MAX_VOUCHER_LIFETIME_MS} milliseconds after the request. Single use: the matching invite upload burns the hash for that bound `m/<address>` only."
            ),
            "x-lastdb-cloud-status": "contract-only",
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
                "Contract only. No account. The caller presents the raw voucher and request address. LastDB Cloud hashes the voucher, verifies that the stored hash is unused, unexpired, and bound to `address`, atomically burns it and reserves write-once `m/<address>`, and returns one presigned PUT for `m/<address>` with `If-None-Match: *`, at most {MAX_MAILBOX_UPLOAD_BYTES} bytes, bound to `size` and `sha256`, valid for {PRESIGN_TTL_SECONDS} seconds. A later upload with the same voucher is rejected, and an existing object at `m/<address>` answers HTTP 409 `{ALREADY_EXISTS_CODE}`."
            ),
            "x-lastdb-cloud-status": "contract-only",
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
                "409": error(&format!("{ALREADY_EXISTS_CODE}: m/<address> is write-once and already exists")),
                "413": error("size exceeds 64 KiB"),
                "429": error(&format!("{RATE_LIMITED_CODE}: per-IP rate limit or registering account {QUOTA_BYTES_FIELD}"))
            }
        }
    })
}

fn public_read(kind: &str, prefix: &str) -> Value {
    json!({
        "get": {
            "servers": [
                {
                    "url": "https://{mailbox_host}",
                    "description": "Public mailbox object origin (environments.json: mailbox_origin). Reads need no account. Listing is not a route.",
                    "variables": { "mailbox_host": { "default": "mailbox.lastdb-cloud.example" } }
                }
            ],
            "summary": format!("Public GET of one {kind} object"),
            "description": format!("https://{{mailbox_host}}/{prefix}/{{address}} (environments.json: mailbox_origin). Missing and empty are both 404. No account and no listing."),
            "x-lastdb-cloud-status": "contract-only",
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
