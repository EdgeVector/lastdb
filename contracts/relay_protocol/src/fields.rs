//! Canonical `ErrorAnswer::field` wire strings shared by relays and clients.

/// Canonical values of [`crate::ErrorAnswer::field`].
pub mod error_fields {
    /// Request header `X-LastDB-Relay-Protocol` names an unsupported version (426).
    pub const REQUEST_PROTOCOL: &str = "request.protocol";
    /// Request header `X-LastDB-Relay-Protocol` is missing (401).
    pub const RELAY_PROTOCOL: &str = "relay_protocol";
    /// Request header `X-LastDB-Signer`, or a body `signer` field, is missing or malformed.
    pub const SIGNER: &str = "signer";
    /// Database id header or body field is missing, malformed, or mismatched.
    pub const DATABASE_ID: &str = "database_id";
    /// `log.changed` `databases` is empty, too long, repeats a database, or does not start with
    /// `database_id`.
    pub const DATABASES: &str = "databases";
    /// A body `stream` field is missing or malformed.
    pub const STREAM: &str = "stream";
    /// Request header `X-LastDB-Issued-At` is missing, malformed, or outside skew window.
    pub const ISSUED_AT_SECS: &str = "issued_at_secs";
    /// Request header `X-LastDB-Nonce` is missing, malformed, or already seen.
    pub const NONCE: &str = "nonce";
    /// Request header `X-LastDB-Signature` is missing, malformed, or does not verify.
    pub const SIGNATURE: &str = "signature";

    /// Request JSON body could not be parsed or exceeded the payload limit.
    pub const BODY: &str = "body";
    /// `seq` field is missing, zero, or out of range.
    pub const SEQ: &str = "seq";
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
    /// An entry's `seq` is missing, non-monotonic, or conflicts with stored history.
    pub const ENTRIES_SEQ: &str = "entries.seq";
    /// An entry names a file blob that is not committed on the relay.
    pub const ENTRIES_FILE: &str = "entries.file";
    /// A `creation` entry conflicts with the database's installed creation or another creation in the batch.
    pub const ENTRIES_CREATION: &str = "entries.creation";
    /// An entry's `signer` does not match the caller or stream owner.
    pub const ENTRIES_SIGNER: &str = "entries.signer";
    /// An entry's `stream` is not 64 lowercase hex.
    pub const ENTRIES_STREAM: &str = "entries.stream";
    /// A member entry's signed `time_ms` is too far in the future.
    pub const ENTRIES_TIME: &str = "entries.time";

    /// `segment` object is missing, duplicated with `entries`, or malformed.
    pub const SEGMENT: &str = "segment";
    /// `segment.stream` is not 64 lowercase hex.
    pub const SEGMENT_STREAM: &str = "segment.stream";
    /// `segment.first_seq` is zero or out of order with the stream head.
    pub const SEGMENT_FIRST_SEQ: &str = "segment.first_seq";
    /// `segment.last_seq` is below `segment.first_seq`.
    pub const SEGMENT_LAST_SEQ: &str = "segment.last_seq";
    /// `segment.last_entry_id` is not 64 lowercase hex.
    pub const SEGMENT_LAST_ENTRY_ID: &str = "segment.last_entry_id";
    /// `segment.blob_id` is not 64 lowercase hex or names no committed blob.
    pub const SEGMENT_SHA256: &str = "segment.blob_id";
    /// `segment.bytes` is zero or above the relay's blob limit.
    pub const SEGMENT_BYTES: &str = "segment.bytes";

    /// Blob `sha256` field is malformed, missing, or names a protected manifest.
    pub const BLOB_ID: &str = "blob_id";
    /// The opaque attachment filename is malformed or on the wrong route.
    pub const FILE_NAME: &str = "file_name";
    /// Blob `bytes` field is zero, mismatched, or above the relay's blob limit.
    pub const BYTES: &str = "bytes";
    /// `blob.put` `stage` field is not `begin` or `commit`.
    pub const STAGE: &str = "stage";
    /// `blob.list` `after` field is not 64 lowercase hex.
    pub const AFTER: &str = "after";
    /// Committed blob digest not found on `blob.get`.
    pub const BLOB_SHA256: &str = "blob.blob_id";
    /// Presigned upload token is invalid or expired.
    pub const UPLOAD_TOKEN: &str = "upload.token";
    /// Presigned URL expiry timestamp (`expires_at_ms`) has passed.
    pub const EXPIRES_AT_MS: &str = "expires_at_ms";
    /// Presigned URL signing secret (`presign.secret`) is malformed.
    pub const PRESIGN_SECRET: &str = "presign.secret";

    /// The publisher's subscription reports a failed payment. Sent with PaymentRequired.
    pub const PAYMENT_FAILED: &str = "payment.failed";
    /// Caller is not the database's owner or the database has no installed creation yet.
    pub const OWNER: &str = "owner";
    /// Caller's grant role does not permit the requested operation.
    pub const ROLE: &str = "role";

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
    pub const MANIFEST_SHA256: &str = "manifest_blob_id";
    /// Snapshot manifest blob length disagrees with the snapshot entry.
    pub const MANIFEST_BYTES: &str = "manifest_bytes";

    /// Relay data directory I/O failure (500 `unavailable`).
    pub const DATA_DIR: &str = "data_dir";
    /// Internal storage or relay infrastructure failure (500 `unavailable`).
    pub const STORAGE: &str = "storage";
}
