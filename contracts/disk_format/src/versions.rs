//! Canonical on-disk format versions, markers, envelope constants, and storage caps.

manifest_consts! {
    /// The home format of this build. It is the writer format this build puts in the home
    /// marker (`<id>/data/home-format`), and the highest minimum reader format it opens: a
    /// build opens a home when `HOME_FORMAT >= min_reader` of that home. A stored addition
    /// that an older build reads correctly (it ignores what it does not know) raises only
    /// this number.
    pub const HOME_FORMAT: u32 = 46;

    /// The default minimum reader format of a home this build writes: the oldest home format that
    /// reads what this build stores without misreading it, and keeps it correct when it
    /// writes. It rises only for a change an older build would misread or break: then CI
    /// asks for a declared reason (`scripts/ci/check_contracts.py`). Never above
    /// [`HOME_FORMAT`].
    // Each value HOME_MIN_READER takes, and why an older build would misread the home:
    // min_reader 33: the home marker itself became `writer=` and `min_reader=` lines; a build
    //   of format 32 or older reads only `format=<n>`.
    // min_reader 36: the read link a received database's registry row keeps
    //   (`databases/registry.json` `read_key.link`) is a share link v2 (`lastdb-read-v2.`,
    //   contracts/portable_formats); a build of format 35 or older opens only
    //   `lastdb-read-v1.` and refuses the registry.
    // min_reader 37: every stored frame starts with the format byte 0x01 and its header holds a
    //   two-byte feature level and no release version; a build of format 36 reads none of them.
    // min_reader 38: stored replay stamps name `time_ms` and `stream`, the creation entry moved
    //   to `share/cited/creation`, the content key comes from `store.content`, and the store
    //   descriptor, data file footer and block header are big-endian; a build of format 37
    //   misreads all four.
    // min_reader 40: stored rows name their members with glossary words (stamps `seq`, `signer`,
    //   `time_ms`; share heads and grants `stream`, `seq`, `entry_id`; stream heads `time_ms`,
    //   `paused`; the spool `seq`, `signer`, `stream`, `opened_head`; retention `ttl_ms`, in
    //   milliseconds); a build of format 39 reads none of those rows.
    pub const HOME_MIN_READER: u32 = 40;

    /// Only stores that rely on deferred file reads need this higher floor.
    // min_reader 41: a format 40 reader can omit remote-only attachments from
    //   a new snapshot because it inventories only resident file rows.
    pub const DEFERRED_FILE_MIN_READER: u32 = 41;
    // min_reader 42: only this version can preserve an explicitly missing
    // file marker while carrying its record through another snapshot.
    pub const MISSING_FILE_MIN_READER: u32 = 42;
    // min_reader 44: an older reader would use the original edit position
    // for the replacement ciphertext and could lose a repaired attachment.
    pub const REPAIRED_FILE_MIN_READER: u32 = 44;
    // min_reader 46: only this version stores a record file as ordered 16 MiB
    // CAS chunks (`fb:…:cNNNN`) with a `file_chunks` map on the record. An
    // older reader would open one CAS blob for the whole marker and miss the
    // chunk rows, or refuse a marker above the single-blob limit. (Format 45
    // already shipped on main for unrelated accepted-body work.)
    pub const CHUNKED_FILE_MIN_READER: u32 = 46;

    /// The marker this build writes into a new home: `writer=<HOME_FORMAT>` and
    /// `min_reader=<HOME_MIN_READER>`, one line each, in that order. A reader reads those two
    /// lines and ignores later `name=value` lines ([`read_home_marker`]). The file is local
    /// to the home and never in a snapshot.
    pub const HOME_FORMAT_BYTES: &[u8] = b"writer=46\nmin_reader=40\n";

    /// The `format=<HOME_FORMAT>` line of `lastdbd --accepted-home-format`. The daemon also
    /// prints `min_reader=<HOME_MIN_READER>` on the next line. `lastdb upgrade` refuses a
    /// build whose format is below a home marker's `min_reader`, and refuses a build whose
    /// published `min_reader` is above a home's `writer` (that home still holds the older
    /// shape; move with `lastdb home`).
    pub const ACCEPTED_HOME_FORMAT_BYTES: &[u8] = b"format=46\n";

    /// The most bytes a home marker may have.
    pub const HOME_MARKER_MAX_BYTES: usize = 4096;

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
    /// Plaintext window of one native file chunk when chunking is in use (`16 MiB`).
    /// Each sealed chunk fits one run value.
    pub const RECORD_FILE_CHUNK_BYTES: u64 = 16 * 1024 * 1024;
    /// Maximum plaintext size of a chunked record file (`1 GiB`).
    // Bound by pending native-write memory (`PENDING_MEMORY_BYTES` = 512 MiB):
    // transfer seal stages every sealed chunk into the accepted note before
    // commit, so the advertised ceiling must fit under that allowance.
    pub const MAX_CHUNKED_RECORD_FILE_BYTES: u64 = 256 * 1024 * 1024;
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
    /// Exclusive upper bound on signed-log `time_ms` (`2100-01-01T00:00:00Z`),
    /// matching `mutation_log::LAMPORT_LIMIT`.
    pub const MAX_ORDERING_MS: u64 = 4_102_444_800_000;
}

/// Compile-time guard tying `HOME_FORMAT_BYTES` and `ACCEPTED_HOME_FORMAT_BYTES` to
/// `HOME_FORMAT` and `HOME_MIN_READER`, and `LAYOUT_BYTES` to `LAYOUT_NAME` and
/// `LAYOUT_VERSION`.
const _: () = {
    assert!(HOME_MIN_READER <= HOME_FORMAT);
    assert!(DEFERRED_FILE_MIN_READER <= HOME_FORMAT);
    assert!(CHUNKED_FILE_MIN_READER <= HOME_FORMAT);
    assert!(RECORD_FILE_CHUNK_BYTES <= MAX_RECORD_FILE_BYTES);
    assert!(MAX_RECORD_FILE_BYTES < MAX_CHUNKED_RECORD_FILE_BYTES);
    let Some(marker) = read_home_marker(HOME_FORMAT_BYTES) else {
        panic!("HOME_FORMAT_BYTES is not a home marker");
    };
    assert!(marker.writer == HOME_FORMAT && marker.min_reader == HOME_MIN_READER);
    assert!(decimal_line(ACCEPTED_HOME_FORMAT_BYTES, b"format=") == HOME_FORMAT);
    assert!(decimal_line(LAYOUT_BYTES, b"lastdb-store ") == LAYOUT_VERSION);
    let name = LAYOUT_NAME.as_bytes();
    let mut i = 0;
    while i < name.len() {
        assert!(LAYOUT_BYTES[i] == name[i]);
        i += 1;
    }
    assert!(LAYOUT_BYTES[name.len()] == b' ');
};

/// The two numbers of a home marker (`<id>/data/home-format`).
///
/// ```text
/// writer=<n>\n          the highest home format that wrote the home
/// min_reader=<n>\n      the oldest home format that may open it
/// <name>=<value>\n      later lines: ignored by a reader that does not know them
/// ```
///
/// Numbers are decimal with no leading zero, and `min_reader <= writer`. This is the rule of
/// SQLite's read and write versions and of ext4's incompatible features: a build of format
/// `F` opens the home when `F >= min_reader`, reads and writes it, and on open raises the
/// marker to `writer = max(writer, F)` and `min_reader = max(min_reader, its
/// HOME_MIN_READER)`. Nothing lowers either number. So an older build that is still a reader
/// of the home (a rollback) opens it, and a home moves only when `min_reader` rises.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HomeMarker {
    /// The highest home format that wrote the home.
    pub writer: u32,
    /// The oldest home format that may open the home.
    pub min_reader: u32,
}

impl HomeMarker {
    /// The marker this build writes into a new home.
    #[must_use]
    pub const fn this_build() -> Self {
        Self {
            writer: HOME_FORMAT,
            min_reader: HOME_MIN_READER,
        }
    }

    /// True when a build of home format `format` opens a home with this marker.
    #[must_use]
    pub const fn opened_by(self, format: u32) -> bool {
        self.min_reader <= format
    }

    /// The marker after this build opened the home: each number raised to this build's, never
    /// lowered.
    #[must_use]
    pub const fn after_open(self) -> Self {
        Self {
            writer: if self.writer > HOME_FORMAT {
                self.writer
            } else {
                HOME_FORMAT
            },
            min_reader: if self.min_reader > HOME_MIN_READER {
                self.min_reader
            } else {
                HOME_MIN_READER
            },
        }
    }

    /// The bytes of the marker: the two lines and nothing else.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        format!("writer={}\nmin_reader={}\n", self.writer, self.min_reader).into_bytes()
    }
}

/// Read a home marker. `None` for bytes that are not the marker form: damage, or a home of a
/// home format from before the marker had two numbers (`format=<n>`), which no build reads.
#[must_use]
pub const fn read_home_marker(bytes: &[u8]) -> Option<HomeMarker> {
    if bytes.len() > HOME_MARKER_MAX_BYTES {
        return None;
    }
    let Some((writer, at)) = number_line(bytes, 0, b"writer=") else {
        return None;
    };
    let Some((min_reader, mut at)) = number_line(bytes, at, b"min_reader=") else {
        return None;
    };
    if min_reader > writer {
        return None;
    }
    // Later lines: `name=value\n`, each ignored.
    while at < bytes.len() {
        let start = at;
        let mut equals = false;
        while at < bytes.len() && bytes[at] != b'\n' {
            if bytes[at] == b'=' && at > start {
                equals = true;
            }
            at += 1;
        }
        if at == bytes.len() || !equals {
            return None;
        }
        at += 1;
    }
    Some(HomeMarker { writer, min_reader })
}

/// `prefix`, a decimal number with no leading zero that fits a `u32`, and `\n`, at `at`.
/// The number and the index after the line feed.
const fn number_line(bytes: &[u8], at: usize, prefix: &[u8]) -> Option<(u32, usize)> {
    let mut i = 0;
    while i < prefix.len() {
        if at + i >= bytes.len() || bytes[at + i] != prefix[i] {
            return None;
        }
        i += 1;
    }
    let first = at + prefix.len();
    let mut j = first;
    let mut parsed: u64 = 0;
    while j < bytes.len() && bytes[j].is_ascii_digit() {
        parsed = parsed * 10 + (bytes[j] - b'0') as u64;
        if parsed > u32::MAX as u64 {
            return None;
        }
        j += 1;
    }
    if j == first || j >= bytes.len() || bytes[j] != b'\n' {
        return None;
    }
    if bytes[first] == b'0' && j > first + 1 {
        return None;
    }
    #[allow(
        clippy::cast_possible_truncation,
        reason = "checked against u32::MAX above"
    )]
    Some((parsed as u32, j + 1))
}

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
