//! Canonical HKDF/HMAC key-derivation domains, AEAD AAD tags, and on-disk hash domain labels.
//!
//! Changing any constant in this module changes derived keys, stored MACs, or content hashes
//! for existing LastDB homes on disk.

manifest_consts! {
    // --- HKDF-SHA256 & HMAC-SHA256 key derivations ---

    /// Master content-key HKDF salt (`fold_db/crates/core/src/crypto.rs`).
    pub const CONTENT_KEY_SALT: &[u8] = b"fold:e2e:v1";
    /// Master content-key HKDF info (`fold_db/crates/core/src/crypto.rs`).
    pub const CONTENT_KEY_INFO: &[u8] = b"fold:content-key";

    /// Key label of the key of the records store (`records/`): the Unified key rule
    /// `derive(read key, "store.records", empty)`.
    pub const STORE_RECORDS_LABEL: &str = "store.records";
    /// Key label of the key of the file blob store (`blobs/`):
    /// `derive(read key, "store.blobs", empty)`.
    pub const STORE_BLOBS_LABEL: &str = "store.blobs";
    /// `local-file-refs.enc` HKDF info from master content key (also its AEAD AAD).
    pub const LOCAL_FILE_REFS_KEY_INFO: &[u8] = b"lastdb-local-file-refs-v1";
    /// `local-file-refs.enc` AES-256-GCM AAD.
    pub const LOCAL_FILE_REFS_AAD: &[u8] = b"lastdb-local-file-refs-v1";

    /// Key label of the key of one encrypted block:
    /// `derive(records key or blobs key, "store.block", chunk id(16))`.
    pub const STORE_BLOCK_LABEL: &str = "store.block";

    /// Key label of the key of a file blob: `derive(read key, "key.blob", SHA-256(plain file))`.
    pub const KEY_BLOB: &str = "key.blob";
    /// Key label of the nonce of a file blob: the first 12 bytes of
    /// `derive(blob key, "key.blob-nonce", empty)`.
    pub const KEY_BLOB_NONCE: &str = "key.blob-nonce";

    /// Context of the creation salt of the personal database: `db.salt` of the Unified key
    /// rule over the node seed and this context (`lastdb_node/src/personal_identity.rs`).
    pub const PERSONAL_SALT_CONTEXT: &[u8] = b"personal";
    /// Context prefix of the creation salt of a database made with an idempotency key
    /// (`prefix || key`, `lastdb_node/src/database_birth.rs`).
    pub const KEYED_SALT_CONTEXT_PREFIX: &[u8] = b"keyed:";

    /// App-registry publisher signing key HKDF info (`lastdb_node/src/cloud/enrollment.rs`).
    pub const APP_PUBLISHER_KEY_INFO: &[u8] = b"lastdb:app-registry:publisher-key:v1";
    /// Deterministic credentials-recovery device ID HKDF info (`lastdb_node/src/cloud/enrollment.rs`).
    pub const CREDENTIALS_RECOVERY_DEVICE_ID_INFO: &[u8] = b"lastdb:credentials-recovery:device-id:v1";

    /// Key label of the blind key of a record key space:
    /// `derive(read key, "key.blind", field key id)` (`fold_db/crates/model/src/field_key_codec.rs`).
    pub const KEY_BLIND: &str = "key.blind";
    /// Blinded storage-hash HMAC-SHA256 message prefix (`b"hk|v1\0" || field_key_id || b"\0" || api_hash`).
    pub const STORAGE_HASH_PREFIX: &[u8] = b"hk|v1\0";

    // --- At-rest content-key proof ---

    /// Fixed key in `metadata` holding the sealed content-key proof.
    pub const CONTENT_KEY_PROOF_KEY: &[u8] = b"__content_key_proof_v1";
    /// Plaintext sealed under [`CONTENT_KEY_PROOF_KEY`].
    pub const CONTENT_KEY_PROOF_VALUE: &[u8] = b"lastdb-content-key-proof-v1";

    // --- On-disk hash / identity / cursor / share domain tags ---

    /// Record space ID SHA-256 domain tag.
    pub const RECORD_SPACE_DOMAIN: &[u8] = b"lastdb:record-space:v1";
    /// Alternate key ID SHA-256 domain tag.
    pub const ALTERNATE_KEY_DOMAIN: &[u8] = b"lastdb:alternate-key:v1";
    /// Fixed alternate-key work row ID = base64url(sha256(`"lastdb:alternate-key-work:v1"`)).
    pub const ALTERNATE_KEY_WORK_ID: &str = "48wzG0d8ZbXFyeaajru1tsIeSjp9km2J7hbtlfEwi5g";
    /// Record revision SHA-256 domain tag.
    pub const RECORD_REVISION_DOMAIN: &[u8] = b"lastdb-record-revision-v2\0";
    /// Schema id SHA-256 domain tag: the id is this tag and the JCS form of the
    /// schema's identity document (`schema_types::schema_id`). It is the catalog
    /// identity and the portable definition id at once.
    pub const SCHEMA_ID_DOMAIN: &[u8] = b"lastdb:schema-id:v2\0";
    /// Replay schema-replace receipt SHA-256 domain tag.
    pub const REPLAY_SCHEMA_REPLACE_DOMAIN: &[u8] = b"lastdb-personal-schema-replace-v1";
    /// Replay schema-drop receipt SHA-256 domain tag.
    pub const REPLAY_SCHEMA_DROP_DOMAIN: &[u8] = b"lastdb-personal-schema-drop-v1";

    /// Key-comparison payload domain tag.
    pub const KEY_COMPARISON_TAG: &str = "lastdb-key-comparison-v2";
    /// Key-comparison token prefix.
    pub const KEY_COMPARISON_PREFIX: &str = "kc1:";
    /// Primary-key query cursor prefix.
    pub const QUERY_CURSOR_PREFIX: &str = "qc1:";
    /// Alternate-key query cursor prefix.
    pub const ALTERNATE_CURSOR_PREFIX: &str = "ak2:";

    /// Share read-link wire prefix.
    pub const SHARE_LINK_PREFIX: &str = "lastdb-read-v1.";
}
