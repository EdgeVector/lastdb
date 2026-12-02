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

    /// `blob.drop` `snapshot` stream position is invalid or moved.
    pub const SNAPSHOT: &str = "snapshot";
    /// `blob.drop` `heads` list is invalid or a stream head moved.
    pub const HEADS: &str = "heads";
    /// `log.trim` snapshot `through` position is invalid or regressed.
    pub const THROUGH: &str = "through";
    /// Named entry has the wrong kind (expected `snapshot`).
    pub const KIND: &str = "kind";
    /// Trim refused because an entry's kind or namespace is not trimmable.
    pub const NAMESPACE: &str = "namespace";
    /// Snapshot manifest blob digest is missing.
    pub const MANIFEST_SHA256: &str = "manifest_sha256";
    /// Snapshot manifest blob length disagrees with the snapshot entry.
    pub const MANIFEST_BYTES: &str = "manifest_bytes";

    /// Internal storage or relay infrastructure failure (500 `unavailable`).
    pub const STORAGE: &str = "storage";
}
