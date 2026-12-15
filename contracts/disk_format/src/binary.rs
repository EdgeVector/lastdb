//! Canonical binary format magics, versions, framing sizes, and limits for all 6
//! `vendor/laststore` on-disk file formats plus authenticated checkpoints.

manifest_consts! {
    // 1. Run Home Descriptor (`laststore-run-home-v2`, 64 bytes clear)
    pub const RUN_HOME_MARKER: &str = "laststore-run-home-v2";
    pub const RUN_HOME_MAGIC: &[u8; 8] = b"LDRHOME4";
    pub const RUN_HOME_VERSION: u32 = 1;
    pub const RUN_HOME_BYTES: usize = 64;
    /// Descriptor layout: magic at 0..8, version (u32 LE) at 8..12, zero at 12..16, the store
    /// id (16 bytes) at 16..32, zero at 32..60, CRC-32 (IEEE, LE) of bytes 0..60 at 60..64.
    pub const DESCRIPTOR_VERSION_AT: usize = 8;
    pub const DESCRIPTOR_ZERO_AT: usize = 12;
    pub const DESCRIPTOR_ID_AT: usize = 16;
    pub const DESCRIPTOR_SECOND_ZERO_AT: usize = 32;
    pub const DESCRIPTOR_CRC_AT: usize = 60;

    // 2. Encrypted Frame (`LSF1`, v2)
    pub const FRAME_MAGIC: [u8; 4] = *b"LSF1";
    pub const FRAME_VERSION: u8 = 2;
    pub const FRAME_FLAG_ZSTD: u8 = 1;
    pub const FRAME_HEADER_SIZE: usize = 48;
    pub const FRAME_TAG_SIZE: usize = 16;
    pub const FRAME_MIN_ENCODED_LEN: usize = FRAME_HEADER_SIZE + FRAME_TAG_SIZE;
    pub const FRAME_LEN_BYTES: usize = 8;
    pub const FRAME_MAX_DECOMPRESSED_BYTES: usize = 64 << 20;

    // 3. Run File (`.ldrun`) Footer & Block Structure
    pub const RUN_SUFFIX: &str = ".ldrun";
    pub const RUN_FOOTER_MAGIC: [u8; 8] = *b"LDRUN\x01\0\0";
    pub const RUN_FOOTER_VERSION: u32 = 1;
    pub const RUN_FOOTER_BYTES: usize = 64;
    pub const RUN_INDEX_COUNTER_BASE: u64 = 1 << 62;
    pub const RUN_TOP_COUNTER: u64 = 1 << 63;
    pub const MAX_RUN_KEY_BYTES: usize = 64 * 1024;
    pub const MAX_RUN_VALUE_BYTES: usize = 32 * 1024 * 1024;
    pub const MAX_TOP_BYTES: usize = 64 * 1024 * 1024;
    pub const MAX_INDEX_ENTRIES: usize = 1 << 24;
    pub const RUN_BLOCK_BYTES: usize = 16 * 1024;
    pub const RUN_INDEX_BYTES: usize = 16 * 1024;
    pub const BLOOM_BITS_PER_KEY: usize = 10;
    pub const BLOOM_PROBES: u8 = 7;
    pub const MAX_FILTER_BYTES: usize = 64 * 1024 * 1024;

    // 4. CURRENT Manifest (`CURRENT`, one LSF1 frame)
    pub const CURRENT_FILE: &str = "CURRENT";
    pub const RUNS_DIR: &str = "runs";
    pub const CURRENT_MAGIC: &[u8; 8] = b"LDRCUR2\0";
    pub const MAX_LEVELS: usize = 32;
    pub const MAX_LEVEL_RUNS: usize = 4096;
    pub const MAX_CURRENT_BYTES: usize = 64 << 20;

    // 5. Commit Log (`commit-log/<seq:020>.log`)
    pub const COMMIT_LOG_DIR: &str = "commit-log";
    pub const COMMIT_LOG_SUFFIX: &str = ".log";
    pub const COMMIT_LOG_FILE_BYTES: u64 = 16 << 20;
    pub const COMMIT_LOG_MAX_FILES: usize = 4096;
    pub const COMMIT_LOG_MAX_PAYLOAD: usize = 32 * 1024 * 1024;

    // 6. Authenticated Checkpoints (`CheckpointSpec`, one LSF1 frame)
    pub const CAS_DELETE_FILE: &str = "CAS_DELETE";
    pub const CAS_DELETE_MAGIC: &[u8; 8] = b"LDRCAS1\0";
    pub const CAS_DELETE_MAX_BYTES: usize = 8 << 20;

    pub const NODE_CLEANUP_FILE: &str = "NODE_CLEANUP";
    pub const NODE_CLEANUP_MAGIC: &[u8; 8] = b"LDRCLN1\0";
    pub const NODE_CLEANUP_MAX_BYTES: usize = 16 * 1024;

    // --- Spool entry value (`accepted_entries/<sequence:020>`) ---

    /// A spool entry value is a big-endian `u32` of this many bytes, which holds the length of
    /// the JSON `SpoolEntryMetaRow` after it; the signed entry JSON fills the rest of the value.
    pub const SPOOL_ENTRY_HEADER_LEN_BYTES: usize = 4;
}
