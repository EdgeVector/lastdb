//! Canonical physical collections, namespace routing, KV key prefixes, and key escaping rules.

manifest_consts! {
    // --- Physical collections & namespace routing ---

    /// Logical namespace name for user records (routed to [`RECORDS_COLLECTION`]).
    pub const MAIN_NAMESPACE: &str = "main";
    /// Physical collection in `records` storing user records and indexes.
    pub const RECORDS_COLLECTION: &str = "records";
    /// Physical collection in `records` storing replay state, clocks, change log, and proofs.
    pub const METADATA_NAMESPACE: &str = "metadata";
    /// Physical collection in `records` storing declarative schema definitions.
    pub const SCHEMAS_NAMESPACE: &str = "schemas";
    /// Physical collection in `records` storing schema states and retention indexes.
    pub const SCHEMA_STATES_NAMESPACE: &str = "schema_states";
    /// Physical collection in `blobs` storing encrypted record file blobs.
    pub const CAS_COLLECTION: &str = "cas_blobs";
    /// Reserved collection name rejected by `open_namespace`.
    pub const REGISTRY_COLLECTION: &str = "__native_home";

    /// Physical collection in `records` storing spooled accepted signed entries.
    pub const ACCEPTED_ENTRIES_COLLECTION: &str = "accepted_entries";
    /// Physical collection in `records` storing the spool state row (`ACCEPTED_STATE_KEY`).
    pub const ACCEPTED_STATE_COLLECTION: &str = "accepted_state";
    /// Fixed key inside [`ACCEPTED_STATE_COLLECTION`].
    pub const ACCEPTED_STATE_KEY: &str = "state";


    // --- `records` (logical `main`) key families & prefixes ---

    /// Permitted key family prefixes in `records`.
    pub const RECORD_FAMILIES: &[&str] = &["rk", "ak", "ad", "fi", "dellog"];
    /// Record row prefix (`rk:<space_id>:<esc(blind_hash)>\0<typed_range>`).
    pub const RECORD_PREFIX: &str = "rk:";
    /// Alternate-key index row prefix (`ak:<field_key_id>:<esc(blind_hash)>\0<esc(range)>\0<sha256>`).
    pub const ALTERNATE_ENTRY_PREFIX: &str = "ak:";
    /// Applied delete tombstone family (`ad:<record_key>`).
    pub const APPLIED_DELETE_FAMILY: &str = "ad";
    /// Inline file attachment family (`fi:<record_key>`).
    pub const INLINE_FILE_FAMILY: &str = "fi";
    /// Record delete audit ledger family (`dellog\0<ts_nanos:020>:<uuid>`).
    pub const DELETE_AUDIT_FAMILY: &str = "dellog";
    /// Fixed key in `records` holding `versions::KEY_FORMAT_VALUE`.
    pub const CURRENT_KEY_FORMAT_KEY: &str = "layout:keys";
    /// Retired prefix refused on open/validation in `records`.
    pub const RETIRED_ADE_PREFIX: &str = "ade:";

    // --- `cas_blobs` (`blobs`) prefixes ---

    /// Record file blob key prefix (`fb:<space_id>:<sha256(record_key)>:<stream>:<seq:020>[:cNNNN]`).
    pub const RECORD_FILE_PREFIX: &str = "fb:";

    // --- `metadata` key prefixes & fixed keys ---

    pub const REPLAY_WINNER_PREFIX: &str = "signed-replay-winner:";
    /// Per-field schema replay provenance prefix (`signed-replay-winner:schema-fields:<sha256(schema)>`).
    pub const REPLAY_WINNER_SCHEMA_FIELDS_PREFIX: &str = "signed-replay-winner:schema-fields:";
    pub const REPLAY_FILE_WINNER_PREFIX: &str = "signed-replay-file-winner:";
    pub const REPLAY_INLINE_WINNER_PREFIX: &str = "signed-replay-inline-winner:";
    pub const REPLAY_DELETE_WINNER_PREFIX: &str = "signed-replay-delete-winner:";
    pub const REPLAY_FIELDS_PREFIX: &str = "signed-replay-fields:";
    /// Schema index prefix for deferred `file_required` replay fields (`signed-replay-fields:schema:<space>:<digest>`).
    pub const REPLAY_FIELDS_SCHEMA_PREFIX: &str = "signed-replay-fields:schema:";
    /// Live-epoch creation stamp prefix for records (`signed-replay-created:record:<hash>`),
    /// schema live-epoch origins (`signed-replay-created:schema:<sha256(schema)>`), and
    /// compatible schema declaration history (`signed-replay-created:schema-decl:<sha256(schema)>:...`).
    pub const REPLAY_CREATED_PREFIX: &str = "signed-replay-created:";
    /// Compatible live-epoch schema declaration history prefix
    /// (`signed-replay-created:schema-decl:<sha256(schema)>:<time_ms_hex>:<seq_hex>:<stream_sha256>`).
    pub const REPLAY_CREATED_SCHEMA_DECL_PREFIX: &str = "signed-replay-created:schema-decl:";
    pub const REPLAY_DROP_WINNER_PREFIX: &str = "signed-replay-drop-winner:";
    /// Schema-level replay fence prefix (`signed-replay-drop-winner:schema-fence:<sha256(schema)>`).
    pub const REPLAY_DROP_WINNER_SCHEMA_FENCE_PREFIX: &str = "signed-replay-drop-winner:schema-fence:";
    pub const REPLAY_DROP_PREFIX: &str = "signed-replay-drop:";
    pub const REPLAY_CHAIN_PREFIX: &str = "signed-replay-chain:";
    pub const REPLAY_HEAD_PREFIX: &str = "signed-replay-head:";
    pub const REPLAY_RECEIPT_PREFIX: &str = "signed-replay-receipt:";
    pub const SIGNED_LOG_PREFIX: &str = "signed-log:";
    pub const SIGNED_LOG_MAX_KEY_BYTES: usize = 512;
    /// `signed-log:` sub-key storing the database's verified signed birth entry.
    pub const SIGNED_LOG_SHARE_CREATION: &str = "share/cited/creation";
    /// `signed-log:` sub-key storing the owner's latest device heads.
    pub const SIGNED_LOG_SHARE_HEADS: &str = "share/heads";
    /// `signed-log:` sub-prefix storing cited grant/proposal header stubs.
    pub const SIGNED_LOG_SHARE_CITED_PREFIX: &str = "share/cited/";
    /// `signed-log:` sub-prefix storing owner grant stubs by grantee and entry hash.
    pub const SIGNED_LOG_SHARE_GRANT_PREFIX: &str = "share/grant/";
    /// `signed-log:` sub-prefix storing proposal decision markers (`published` / `not_accepted`).
    pub const SIGNED_LOG_SHARE_DECIDED_PREFIX: &str = "share/decided/";
    /// `signed-log:` sub-prefix storing undecided member proposals on owner devices.
    pub const SIGNED_LOG_SHARE_INBOX_PREFIX: &str = "share/inbox/";
    /// `signed-log:` sub-prefix storing a member's own proposal idempotency rows.
    pub const SIGNED_LOG_SHARE_MINE_PREFIX: &str = "share/mine/";
    /// `signed-log:` sub-prefix storing, by stream, the frame after the head row of a stream
    /// that this build does not understand (`share/held/<signer>:<stream>`). The stream waits
    /// at that frame while a row is there and the build does not understand it.
    pub const SIGNED_LOG_SHARE_HELD_PREFIX: &str = "share/held/";
    /// `signed-log:` sub-prefix storing, by stream, the highest protocol feature level (`needs`)
    /// among the entries this node read of that stream (`share/versions/<signer>:<stream>`):
    /// 2 bytes, big-endian.
    pub const SIGNED_LOG_SHARE_VERSIONS_PREFIX: &str = "share/versions/";
    /// `signed-log:` sub-prefix retaining exact applied data frames whose sealed bodies contain
    /// additive members this build reads past (`data/retained/<entry id>`).
    pub const SIGNED_LOG_DATA_RETAINED_PREFIX: &str = "data/retained/";
    /// The two values of a `share/decided/<proposal hash>` row: the row is this text, not JSON.
    pub const SHARE_DECIDED_PUBLISHED: &str = "published";
    pub const SHARE_DECIDED_NOT_ACCEPTED: &str = "not_accepted";
    /// `signed-log:` sub-prefix storing the kept reply of a grant request by the SHA-256 of
    /// its idempotency scope (`operation/grant/<sha256 hex>`).
    pub const SIGNED_LOG_GRANT_OPERATION_PREFIX: &str = "operation/grant/";
    pub const AUTHOR_CLOCK_PREFIX: &str = "mutation_author_clock:";
    pub const CHANGES_PREFIX: &str = "changes:";
    pub const LOCAL_AUTHOR_KEY: &str = "portable-local-author";

    /// Retired metadata prefixes refused on open/validation.
    pub const RETIRED_META_PREFIXES: &[&str] = &[
        "portable-entry:",
        "portable-inbox:",
        "portable-inbox-index:",
        "portable-progress:",
        "portable-schema:",
        "portable-schema-versions:",
        "portable-replay-state",
        "portable-restore-owner",
        "portable-last-applied-peer",
        "native-shared-schema-scope",
    ];

    // --- `schema_states` prefixes & bounds ---

    /// Scan start byte skipping `\0`-prefixed retention rows in `schema_states`.
    pub const CATALOG_STATE_SCAN_START: &[u8] = &[0x01];
    pub const RETENTION_POLICY_KEY_PREFIX: &str = "\0retention_policy\0";
    pub const RETENTION_HASH_PARTITION_KEY_PREFIX: &str = "\0retention_hash_partition\0";
    pub const RETENTION_AGE_KEY_PREFIX: &str = "\0retention_age\0";
    pub const RETENTION_AGE_LATEST_PREFIX: &str = "\0retention_age_latest\0";

    // --- Key escaping constants ---

    /// Prefix applied to non-UTF-8 KV keys or UTF-8 keys starting with `"b64:"`.
    pub const B64_KEY_PREFIX: &str = "b64:";
    /// Separator byte in `field_key_codec` (`\u{0}`).
    pub const FIELD_KEY_SEP: char = '\u{0}';
    /// Escape byte in `field_key_codec` (`\u{1}`).
    pub const FIELD_KEY_ESC: char = '\u{1}';
    /// String-part terminator in `typed_key` (`\u{1}`).
    pub const TYPED_KEY_TEXT_END: char = '\u{1}';
    /// Escape byte in `typed_key` (`\u{2}`).
    pub const TYPED_KEY_TEXT_ESCAPE: char = '\u{2}';
}

/// Map a logical namespace name to its physical `records` collection name.
#[must_use]
pub fn collection_for_namespace(namespace: &str) -> &str {
    if namespace == MAIN_NAMESPACE {
        RECORDS_COLLECTION
    } else {
        namespace
    }
}
