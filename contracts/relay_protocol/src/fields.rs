//! Canonical `ErrorAnswer::field` wire strings shared by relays and clients.

/// Canonical values of [`crate::ErrorAnswer::field`].
pub mod error_fields {
    /// Request header `X-LastDB-Relay-Protocol` names an unsupported version (426).
    pub const REQUEST_PROTOCOL: &str = "request.protocol";
    /// Request header `X-LastDB-Relay-Protocol` is missing (401).
    pub const RELAY_PROTOCOL: &str = "relay_protocol";
    /// Request header `X-LastDB-Node-Key` is missing or malformed (401).
    pub const NODE_KEY: &str = "node_key";
    /// Database id header or body field is missing, malformed, or mismatched.
    pub const DATABASE_ID: &str = "database_id";
    /// Device id header or body field is missing or malformed.
    pub const DEVICE_ID: &str = "device_id";
    /// Request header `X-LastDB-Issued-At` is missing, malformed, or outside skew window.
    pub const ISSUED_AT: &str = "issued_at";
    /// Request header `X-LastDB-Nonce` is missing, malformed, or already seen.
    pub const NONCE: &str = "nonce";
    /// Request header `X-LastDB-Signature` is missing, malformed, or does not verify.
    pub const SIGNATURE: &str = "signature";

    /// Request JSON body could not be parsed or exceeded the payload limit.
    pub const BODY: &str = "body";
    /// `writer_key` field is missing or malformed.
    pub const WRITER_KEY: &str = "writer_key";
    /// `writer_seq` field is missing, zero, or out of range.
    pub const WRITER_SEQ: &str = "writer_seq";
    /// `from_seq` field is zero or trimmed.
    pub const FROM_SEQ: &str = "from_seq";
    /// `cursor` field is malformed, too long, or combined with conflicting parameters.
    pub const CURSOR: &str = "cursor";
    /// `limit` field is zero or above [`crate::MAX_BATCH`].
    pub const LIMIT: &str = "limit";
    /// `entries` list is empty, too large, or malformed.
    pub const ENTRIES: &str = "entries";
    /// An entry's `database_id` disagrees with the request's `database_id`.
    pub const ENTRIES_DATABASE_ID: &str = "entries.database_id";
    /// An entry's `kind` does not match what the verification step requires.
    pub const ENTRIES_KIND: &str = "entries.kind";
    /// An entry's `writer_seq` is missing, non-monotonic, or conflicts with stored history.
    pub const ENTRIES_WRITER_SEQ: &str = "entries.writer_seq";
    /// An entry's `prev_hash` does not match the expected chain predecessor.
    pub const ENTRIES_PREV_HASH: &str = "entries.prev_hash";
    /// An entry's Ed25519 signature failed verification.
    pub const ENTRIES_SIGNATURE: &str = "entries.signature";
    /// A `birth` entry's `birth_signature` failed verification.
    pub const ENTRIES_BIRTH_SIGNATURE: &str = "entries.birth_signature";
    /// An entry names a file blob that is not committed on the relay.
    pub const ENTRIES_FILE: &str = "entries.file";
    /// A `birth` entry conflicts with the database's installed birth or another birth in the batch.
    pub const ENTRIES_BIRTH: &str = "entries.birth";
    /// An entry's signer (`node_key`) does not match the caller or stream owner.
    pub const ENTRIES_NODE_KEY: &str = "entries.node_key";
    /// An entry's `device_id` is not 64 lowercase hex.
    pub const ENTRIES_DEVICE_ID: &str = "entries.device_id";
    /// A public (`any`) grant named a role other than `read`.
    pub const GRANTS_ANY_ROLE: &str = "grants.any.role";

    /// `segment` object is missing, duplicated with `entries`, or malformed.
    pub const SEGMENT: &str = "segment";
    /// `segment.device_id` is not 64 lowercase hex.
    pub const SEGMENT_DEVICE_ID: &str = "segment.device_id";
    /// `segment.first_seq` is zero or out of order with the stream head.
    pub const SEGMENT_FIRST_SEQ: &str = "segment.first_seq";
    /// `segment.last_seq` is below `segment.first_seq`.
    pub const SEGMENT_LAST_SEQ: &str = "segment.last_seq";
    /// `segment.last_hash` is not 64 lowercase hex.
    pub const SEGMENT_LAST_HASH: &str = "segment.last_hash";
    /// `segment.sha256` is not 64 lowercase hex or names no committed blob.
    pub const SEGMENT_SHA256: &str = "segment.sha256";
    /// `segment.bytes` is zero or above the relay's blob limit.
    pub const SEGMENT_BYTES: &str = "segment.bytes";

    /// Blob `sha256` field is malformed, missing, or names a protected manifest.
    pub const SHA256: &str = "sha256";
    /// Blob `bytes` field is zero, mismatched, or above the relay's blob limit.
    pub const BYTES: &str = "bytes";
    /// `blob.put` `stage` field is not `begin` or `commit`.
    pub const STAGE: &str = "stage";
    /// `blob.list` `after` field is not 64 lowercase hex.
    pub const AFTER: &str = "after";
    /// Committed blob digest not found on `blob.get`.
    pub const BLOB_SHA256: &str = "blob.sha256";
    /// Presigned upload token is invalid or expired.
    pub const UPLOAD_TOKEN: &str = "upload.token";
    /// Presigned URL expiry timestamp (`expires_at_ms`) has passed.
    pub const EXPIRES_AT_MS: &str = "expires_at_ms";
    /// Presigned URL signing secret (`presign.secret`) is malformed.
    pub const PRESIGN_SECRET: &str = "presign.secret";

    /// Caller is not the database's publisher or the database has no installed birth yet.
    pub const PUBLISHER: &str = "publisher";
    /// Caller's grant role does not permit the requested operation.
    pub const ROLE: &str = "role";
    /// Caller lacks an active grant for the database.
    pub const GRANT: &str = "grant";
    /// Account subscription payment is required before storing more relay data.
    pub const PAYMENT_SUBSCRIPTION: &str = "payment.subscription";

    /// `blob.drop` `snapshot` stream position is invalid or moved.
    pub const SNAPSHOT: &str = "snapshot";
    /// `blob.drop` `heads` list is invalid or a stream head moved.
    pub const HEADS: &str = "heads";
    /// `log.trim` snapshot `through` position is invalid or regressed.
    pub const THROUGH: &str = "through";
    /// Stream trim floor file is malformed or could not be updated.
    pub const FLOOR: &str = "floor";
    /// Named entry has the wrong kind (expected `snapshot`).
    pub const KIND: &str = "kind";
    /// Trim refused because an entry's kind or namespace is not trimmable.
    pub const NAMESPACE: &str = "namespace";
    /// Snapshot manifest blob digest is missing.
    pub const MANIFEST_SHA256: &str = "manifest_sha256";
    /// Snapshot manifest blob length disagrees with the snapshot entry.
    pub const MANIFEST_BYTES: &str = "manifest_bytes";

    /// Relay data directory I/O failure (500 `unavailable`).
    pub const DATA_DIR: &str = "data_dir";
    /// Internal storage or relay infrastructure failure (500 `unavailable`).
    pub const STORAGE: &str = "storage";
}
