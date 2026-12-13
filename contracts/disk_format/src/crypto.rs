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

    /// `disk-run` encryption key HKDF info from master content key.
    pub const HOME_KEY_LABEL: &[u8] = b"lastdb/run-home/v2";
    /// `disk-cas` encryption key HKDF info from master content key.
    pub const CAS_KEY_LABEL: &[u8] = b"lastdb/run-home/v2/cas";
    /// `local-file-refs.enc` HKDF info from master content key (also its AEAD AAD).
    pub const LOCAL_FILE_REFS_KEY_INFO: &[u8] = b"lastdb-local-file-refs-v1";
    /// `local-file-refs.enc` AES-256-GCM AAD.
    pub const LOCAL_FILE_REFS_AAD: &[u8] = b"lastdb-local-file-refs-v1";

    /// `laststore` encrypted frame chunk-key HKDF info (salt = `chunk_uuid`).
    pub const FRAME_KEY_INFO: &[u8] = b"laststore/frame/aes-256-gcm/v1";

    /// Record file blob DEK HKDF salt.
    pub const FILE_DEK_SALT: &[u8] = b"lastdb-file-blob-account-v2";
    /// Record file blob DEK HKDF info prefix (`FILE_DEK_INFO_PREFIX || plaintext_sha256`).
    pub const FILE_DEK_INFO_PREFIX: &[u8] = b"file-dek\0";
    /// Record file blob deterministic nonce HKDF salt.
    pub const FILE_NONCE_SALT: &[u8] = b"lastdb-file-blob-account-v2:nonce";
    /// Record file blob deterministic nonce HKDF info.
    pub const FILE_NONCE_INFO: &[u8] = b"aes-256-gcm-nonce";

    /// Owned database content-seed HKDF salt (`lastdb_node/src/host/owned/store.rs`).
    pub const OWNED_CONTENT_DOMAIN: &[u8] = b"lastdb:owned-database:content:v1";

    /// Personal database key-seed HKDF info.
    pub const PERSONAL_DB_KEY_INFO: &[u8] = b"lastdb:personal-database:v1:database-key";
    /// Personal database birth-salt HKDF info.
    pub const PERSONAL_BIRTH_SALT_INFO: &[u8] = b"lastdb:personal-database:v1:birth-salt";
    /// Personal database birth-device HKDF info.
    pub const PERSONAL_BIRTH_DEVICE_INFO: &[u8] = b"lastdb:personal-database:v1:birth-device";

    /// Owned database birth-device HKDF info prefix (`prefix || db_id`).
    pub const OWNED_BIRTH_DEVICE_PREFIX: &[u8] = b"lastdb:owned-database:v1:birth-device:";
    /// Owned/shared database snapshot-device HKDF info prefix (`prefix || db_id`).
    pub const OWNED_SNAPSHOT_DEVICE_PREFIX: &[u8] = b"lastdb:owned-database:v1:snapshot-device:";
    /// Idempotent shared-database create seed HKDF info prefix (`prefix || key`).
    pub const KEYED_SEED_PREFIX: &[u8] = b"lastdb:shared-database:v1:keyed-seed:";
    /// Idempotent shared-database create salt HKDF info prefix (`prefix || key`).
    pub const KEYED_SALT_PREFIX: &[u8] = b"lastdb:shared-database:v1:keyed-salt:";

    /// Moderated proposal owner-seal AES-key HKDF salt (`lastdb_node/src/owner_seal.rs`).
    pub const PROPOSAL_OWNER_SEAL_DOMAIN: &[u8] = b"lastdb:proposal-owner-seal:v1";
    /// Share recipient X25519 key HKDF info (`lastdb_node/src/share_invitation/contact.rs`).
    pub const SHARE_RECIPIENT_X25519_INFO: &[u8] = b"lastdb:share-recipient-x25519:v1";

    /// App-registry publisher signing key HKDF info (`lastdb_node/src/cloud/enrollment.rs`).
    pub const APP_PUBLISHER_KEY_INFO: &[u8] = b"lastdb:app-registry:publisher-key:v1";
    /// Deterministic credentials-recovery device ID HKDF info (`lastdb_node/src/cloud/enrollment.rs`).
    pub const CREDENTIALS_RECOVERY_DEVICE_ID_INFO: &[u8] = b"lastdb:credentials-recovery:device-id:v1";

    /// Field blind-key HMAC-SHA256 extract key (`fold_db/crates/model/src/field_key_codec.rs`).
    pub const FIELD_BLIND_KEY_DOMAIN: &[u8] = b"lastdb-field-blind-key-v1";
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

    /// Signed share contact domain tag.
    pub const SHARE_CONTACT_DOMAIN: &[u8] = b"lastdb:share-contact:v1";
    /// Signed share contact wire prefix.
    pub const SHARE_CONTACT_PREFIX: &str = "lastdb-share-contact-v1.";
    /// Share read-link wire prefix.
    pub const SHARE_LINK_PREFIX: &str = "lastdb-read-v1.";
}
