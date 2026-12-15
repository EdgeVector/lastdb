//! Canonical on-disk format versions, markers, envelope constants, and storage caps.

manifest_consts! {
    /// Current LastDB home disk format version.
    pub const HOME_FORMAT: u32 = 25;

    /// Exact contents of `<id>/data/home-format` for [`HOME_FORMAT`]. The file is local to
    /// the home and never in a snapshot; `lastdb upgrade` compares it with
    /// `lastdbd --accepted-home-format`.
    pub const HOME_FORMAT_BYTES: &[u8] = b"format=25\n";

    /// The name in the marker of the snapshot layout (`<id>/data/layout`).
    pub const LAYOUT_NAME: &str = "lastdb-store";
    /// The snapshot layout this build reads and writes. It never changes once frozen: a later
    /// layout is a new number, with `needs` raised on the snapshot's signed change.
    pub const LAYOUT_VERSION: u32 = 1;
    /// Exact contents of `<id>/data/layout`: [`LAYOUT_NAME`], one space, [`LAYOUT_VERSION`] in
    /// decimal, one line feed.
    pub const LAYOUT_BYTES: &[u8] = b"lastdb-store 1\n";

    /// Record profile number recorded in format metadata.
    pub const RECORD_PROFILE: u16 = 14;

    /// Value stored under `layout:keys` in the `records` collection.
    pub const KEY_FORMAT_VALUE: &[u8] = b"typed-ranges";

    /// Binary/JSON record value container version (`fold_db/crates/model/src/record_value.rs`).
    pub const RECORD_VALUE_VERSION: u8 = 3;

    /// Current schema identity hash algorithm version (`schema_types`).
    pub const IDENTITY_HASH_ALGO_VERSION: u32 = 5;

    /// Spool state row version in `accepted_state/state`.
    pub const SPOOL_STATE_VERSION: u16 = 2;

    /// Spool `AcceptedBody` JSON version.
    pub const ACCEPTED_BODY_VERSION: u16 = 1;

    /// Owned-databases `databases/registry.json` format version.
    pub const REGISTRY_FORMAT: u32 = 2;

    /// Installed-app grants `app-grants.json` format version.
    pub const APP_GRANTS_VERSION: u32 = 2;

    /// Managed-apps `private-lists.json` format version.
    pub const PRIVATE_LISTS_VERSION: u32 = 1;

    /// Native backup registration intent `.native_backup_registration.json` format version.
    pub const NATIVE_BACKUP_REGISTRATION_VERSION: u32 = 1;

    /// Encrypted `local-file-refs.enc` catalog format version.
    pub const LOCAL_FILE_REFS_VERSION: u32 = 1;

    /// `CAS_DELETE` checkpoint JSON intent version.
    pub const CAS_DELETE_INTENT_VERSION: u16 = 1;

    /// `NODE_CLEANUP` checkpoint JSON status version.
    pub const NODE_CLEANUP_VERSION: u32 = 1;

    /// `.shutdown_flush_ready` marker JSON version.
    pub const SHUTDOWN_FLUSH_READY_VERSION: u32 = 1;

    /// `lastdb upgrade step` handoff version (`dto_upgrade`). Every type there bumps it.
    pub const UPGRADE_HANDOFF_VERSION: u32 = 1;

    /// At-rest AES-256-GCM envelope version byte (`0x01`).
    pub const ENVELOPE_VERSION: u8 = 0x01;
    /// AES-256-GCM nonce length in bytes.
    pub const ENVELOPE_NONCE_SIZE: usize = 12;
    /// AES-256-GCM authentication tag length in bytes.
    pub const ENVELOPE_TAG_SIZE: usize = 16;
    /// Minimum encoded envelope size (`1 + 12 + 16 = 29` bytes).
    pub const MIN_ENVELOPE_SIZE: usize = 1 + ENVELOPE_NONCE_SIZE + ENVELOPE_TAG_SIZE;
    /// Per-file envelope overhead in bytes (`u64` form of [`MIN_ENVELOPE_SIZE`]).
    pub const ENVELOPE_OVERHEAD: u64 = MIN_ENVELOPE_SIZE as u64;

    /// Prefix of encrypted KV values (`b"ENB:" || flags(0u8) || envelope`).
    pub const AT_REST_ENC_BINARY_PREFIX: &str = "ENB:";

    /// Maximum plaintext size of a record-attached file (`32 MiB - 29` bytes).
    pub const MAX_RECORD_FILE_BYTES: u64 = 32 * 1024 * 1024 - ENVELOPE_OVERHEAD;
    /// Maximum serialized JSON byte size of one record's field map (64 KiB).
    pub const MAX_RECORD_BYTES: usize = 64 * 1024;
    /// Maximum raw byte length of an inline file attached to a record (64 KiB).
    pub const MAX_INLINE_FILE_BYTES: usize = 64 * 1024;
    /// Maximum byte length of an inline file's `name` or `media_type` label.
    pub const MAX_INLINE_LABEL_BYTES: usize = 255;
    /// Maximum stored byte length of an inline file JSON envelope (`fi:` row).
    pub const MAX_INLINE_STORED_BYTES: usize = MAX_INLINE_FILE_BYTES.div_ceil(3) * 4 + 4096;
    /// Headroom above `MAX_RECORD_BYTES` allowed when replaying stored records.
    pub const REPLAY_RECORD_HEADROOM_BYTES: usize = 1024;
    /// Maximum alternate-key index entries emitted per record.
    pub const MAX_ALTERNATE_ENTRIES: usize = 4096;
    /// Number of newest change-log entries kept per database in `metadata`.
    pub const CHANGES_KEEP: u64 = 250_000;
    /// Exclusive upper bound on signed-log `ordering_ms` (`2100-01-01T00:00:00Z`),
    /// matching `mutation_log::LAMPORT_LIMIT`.
    pub const MAX_ORDERING_MS: u64 = 4_102_444_800_000;
}

/// Compile-time guard tying `HOME_FORMAT_BYTES` to `HOME_FORMAT` and `LAYOUT_BYTES` to
/// `LAYOUT_NAME` and `LAYOUT_VERSION`.
const _: () = {
    assert!(decimal_line(HOME_FORMAT_BYTES, b"format=") == HOME_FORMAT);
    assert!(decimal_line(LAYOUT_BYTES, b"lastdb-store ") == LAYOUT_VERSION);
    let name = LAYOUT_NAME.as_bytes();
    let mut i = 0;
    while i < name.len() {
        assert!(LAYOUT_BYTES[i] == name[i]);
        i += 1;
    }
    assert!(LAYOUT_BYTES[name.len()] == b' ');
};

/// The number in `bytes` = `prefix`, a decimal number with no leading zero, `\n`.
const fn decimal_line(bytes: &[u8], prefix: &[u8]) -> u32 {
    assert!(bytes.len() > prefix.len() + 1);
    let mut i = 0;
    while i < prefix.len() {
        assert!(bytes[i] == prefix[i]);
        i += 1;
    }
    let end = bytes.len() - 1;
    assert!(bytes[end] == b'\n');
    assert!(bytes[prefix.len()] != b'0' || end == prefix.len() + 1);
    let mut parsed: u32 = 0;
    let mut j = prefix.len();
    while j < end {
        assert!(bytes[j].is_ascii_digit());
        parsed = parsed * 10 + (bytes[j] - b'0') as u32;
        j += 1;
    }
    parsed
}
