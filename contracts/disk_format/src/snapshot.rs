//! The snapshot format: what a snapshot holds and what a reader does with each part.
//!
//! A snapshot is the store files of one database at one moment, uploaded byte for byte and
//! named by one signed `log.snapshot` change. The format is locked as it is. The bytes of its
//! files are defined by
//! the other modules of this crate (`binary`, `crypto`, `kv`, `layout`, `versions`). This
//! module adds the two tables that say how a reader treats them:
//!
//! - [`ROW_KINDS`]: every kind of row in the store files and its group. A restorer must
//!   understand the rows of [`RowGroup::Data`], [`RowGroup::RecordState`] and
//!   [`RowGroup::SyncState`]; it removes the rows of [`RowGroup::DeviceLocal`] when it adopts
//!   the files and never depends on their shape. A restoring device keeps its own
//!   `share/mine/` and `operation/grant/` rows across a catch-up and writes them again after
//!   the reset (amendment 7 of the decision).
//! - [`LEVELS`]: for each level of the snapshot, what a reader of this version does with
//!   something it does not know.
//!
//! The manifest (`contracts/snapshots/disk-format.manifest.json`, section `snapshot`) prints
//! both tables, and its generator refuses a kv row of `stored.rs` that has no kind here.

use crate::kv;

/// The group of a kind of row: what a restorer does with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowGroup {
    /// The data: schemas, records, alternate entries, file blobs, the key format row, the
    /// read key proof, the work rows of an alternate key and the retention rules. Frozen; a
    /// restorer must understand it.
    Data,
    /// Which write of a record or schema wins, and state that waits for a file. Frozen.
    RecordState,
    /// The positions, the grant book, the owner's device heads and the receipts of applied
    /// writes a restorer starts from. Frozen.
    SyncState,
    /// State of the device that wrote the files. Not part of the frozen format: a restorer
    /// removes or replaces every row of this group and never reads its shape.
    DeviceLocal,
}

impl RowGroup {
    /// The name of the group in the manifest.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::RecordState => "record_state",
            Self::SyncState => "sync_state",
            Self::DeviceLocal => "device_local_reset",
        }
    }
}

/// One kind of row in the store files.
#[derive(Clone, Copy, Debug)]
pub struct RowKind {
    /// The collection of the row.
    pub collection: &'static str,
    /// The key as `stored.rs` writes it (a pattern, not bytes).
    pub at: &'static str,
    /// The parts of the key prefix shared by every row of this kind, joined without a
    /// separator. Empty when the kind has no prefix of its own (a key is a schema name).
    pub prefix: &'static [&'static str],
    /// What a restorer does with it.
    pub group: RowGroup,
}

macro_rules! row {
    ($collection:expr, $at:literal, [$($part:expr),*], $group:ident) => {
        RowKind { collection: $collection, at: $at, prefix: &[$($part),*], group: RowGroup::$group }
    };
}

const RECORDS: &str = kv::RECORDS_COLLECTION;
const META: &str = kv::METADATA_NAMESPACE;
const LOG: &str = kv::SIGNED_LOG_PREFIX;
const PROOF: &str = match core::str::from_utf8(crate::crypto::CONTENT_KEY_PROOF_KEY) {
    Ok(text) => text,
    Err(_) => panic!("the key proof row key is text"),
};

/// Every kind of row in the store files of a snapshot.
#[rustfmt::skip]
pub const ROW_KINDS: &[RowKind] = &[
    // Data (14)
    row!(RECORDS, "layout:keys", [kv::CURRENT_KEY_FORMAT_KEY], Data),
    row!(RECORDS, "rk:<space_id>:<key>", [kv::RECORD_PREFIX], Data),
    row!(RECORDS, "ak:<field_key_id>:<value>:<primary>", [kv::ALTERNATE_ENTRY_PREFIX], Data),
    row!(RECORDS, "ad:<record_key>", [kv::APPLIED_DELETE_FAMILY, ":"], Data),
    row!(RECORDS, "fi:<record_key>", [kv::INLINE_FILE_FAMILY, ":"], Data),
    row!(kv::CAS_COLLECTION, "fb:<space_id>:<sha256(record_key)>:<stream>:<seq:020>", [kv::RECORD_FILE_PREFIX], Data),
    row!(kv::SCHEMAS_NAMESPACE, "<schema name>", [], Data),
    row!(kv::SCHEMA_STATES_NAMESPACE, "<schema name>", [], Data),
    row!(META, "__content_key_proof_v1", [PROOF], Data),
    row!(RECORDS, "ak:<ALTERNATE_KEY_WORK_ID>:<field_key_id>\\0", [kv::ALTERNATE_ENTRY_PREFIX, crate::crypto::ALTERNATE_KEY_WORK_ID, ":"], Data),
    row!(kv::SCHEMA_STATES_NAMESPACE, "\\0retention_policy\\0<schema>", [kv::RETENTION_POLICY_KEY_PREFIX], Data),
    row!(kv::SCHEMA_STATES_NAMESPACE, "\\0retention_hash_partition\\0...", [kv::RETENTION_HASH_PARTITION_KEY_PREFIX], Data),
    row!(kv::SCHEMA_STATES_NAMESPACE, "\\0retention_age\\0..., \\0retention_age_latest\\0...", [], Data),
    row!(kv::CAS_COLLECTION, "fb:<space_id>:<sha256(record_key)>:<stream>:<seq:020>:cNNNN", [kv::RECORD_FILE_PREFIX], Data),
    // Record state (6)
    row!(META, "signed-replay-{winner,file-winner,inline-winner,delete-winner,drop-winner}:...", [], RecordState),
    row!(META, "signed-replay-winner:schema-fields:<sha256(schema)>", [kv::REPLAY_WINNER_SCHEMA_FIELDS_PREFIX], RecordState),
    row!(META, "signed-replay-fields:record:<hash>", [kv::REPLAY_FIELDS_PREFIX, "record:"], RecordState),
    row!(META, "signed-replay-fields:schema:<space>:<digest>", [kv::REPLAY_FIELDS_SCHEMA_PREFIX], RecordState),
    row!(META, "signed-replay-created:...", [kv::REPLAY_CREATED_PREFIX], RecordState),
    row!(META, "signed-replay-drop:schema:<sha256>", [kv::REPLAY_DROP_PREFIX], RecordState),
    // Sync state (8)
    row!(META, "signed-replay-head:<stream>", [kv::REPLAY_HEAD_PREFIX], SyncState),
    row!(META, "signed-log:share/cited/creation", [LOG, kv::SIGNED_LOG_SHARE_CREATION], SyncState),
    row!(META, "signed-log:share/cited/<hash>, signed-log:share/grant/<grantee>/<hash>", [], SyncState),
    row!(META, "signed-log:share/decided/<proposal hash>", [LOG, kv::SIGNED_LOG_SHARE_DECIDED_PREFIX], SyncState),
    row!(META, "signed-log:share/inbox/<lamport:020>/<hash>", [LOG, kv::SIGNED_LOG_SHARE_INBOX_PREFIX], SyncState),
    row!(META, "signed-log:share/heads", [LOG, kv::SIGNED_LOG_SHARE_HEADS], SyncState),
    row!(META, "signed-replay-receipt:<mutation id hex>", [kv::REPLAY_RECEIPT_PREFIX], SyncState),
    row!(META, "signed-log:data/retained/<entry id>", [LOG, kv::SIGNED_LOG_DATA_RETAINED_PREFIX], SyncState),
    // Device-local, reset by every restorer (12)
    row!(kv::ACCEPTED_STATE_COLLECTION, "state", [kv::ACCEPTED_STATE_KEY], DeviceLocal),
    row!(kv::ACCEPTED_ENTRIES_COLLECTION, "<sequence:020>", [], DeviceLocal),
    row!(kv::ACCEPTED_ENTRIES_COLLECTION, "<sequence:020> (after the header)", [], DeviceLocal),
    row!(META, "portable-local-author", [kv::LOCAL_AUTHOR_KEY], DeviceLocal),
    row!(META, "signed-replay-chain:<device>", [kv::REPLAY_CHAIN_PREFIX], DeviceLocal),
    row!(META, "mutation_author_clock:<stream>", [kv::AUTHOR_CLOCK_PREFIX], DeviceLocal),
    row!(META, "changes:<stream>:<seq>", [kv::CHANGES_PREFIX], DeviceLocal),
    row!(META, "signed-log:share/held/<signer>:<stream>", [LOG, kv::SIGNED_LOG_SHARE_HELD_PREFIX], DeviceLocal),
    row!(META, "signed-log:share/mine/<mutation id>", [LOG, kv::SIGNED_LOG_SHARE_MINE_PREFIX], DeviceLocal),
    row!(META, "signed-log:share/versions/<signer>:<stream>", [LOG, kv::SIGNED_LOG_SHARE_VERSIONS_PREFIX], DeviceLocal),
    row!(META, "signed-log:operation/grant/<sha256(scope)>", [LOG, kv::SIGNED_LOG_GRANT_OPERATION_PREFIX], DeviceLocal),
    row!(RECORDS, "dellog\\0<ts_nanos:020>:<uuid>", [kv::DELETE_AUDIT_FAMILY, "\0"], DeviceLocal),
];

/// What a reader of this version does with something it does not know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unknown {
    /// Read past it. It is not fetched, installed or interpreted.
    Skip,
    /// Leave it where it is, never read it, and carry it through every rewrite.
    Keep,
    /// Install nothing and wait: the snapshot needs a newer LastDB. Never damage.
    NeedsNewer,
    /// Refuse: the bytes are damaged or not of this database.
    Damage,
}

impl Unknown {
    /// The name of the rule in the manifest.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::Keep => "keep",
            Self::NeedsNewer => "pause_needs_newer",
            Self::Damage => "refuse_damage",
        }
    }
}

/// One level of a snapshot and the rule for something unknown at that level.
#[derive(Clone, Copy, Debug)]
pub struct Level {
    /// The level.
    pub level: &'static str,
    /// The rule.
    pub unknown: Unknown,
}

macro_rules! level {
    ($level:literal, $rule:ident) => {
        Level {
            level: $level,
            unknown: Unknown::$rule,
        }
    };
}

/// Every level of a snapshot, with what a reader does with something it does not know.
#[rustfmt::skip]
pub const LEVELS: &[Level] = &[
    level!("signed change: an unknown label, or needs above this build", NeedsNewer),
    level!("manifest: an unknown member of the object or of a file entry", Skip),
    level!("manifest: a version other than this build's", NeedsNewer),
    level!("manifest: no version", Damage),
    level!("file tree: an unknown path that fits the path rule", Skip),
    level!("file tree: a path that does not fit the path rule", Damage),
    level!("marker: another layout number", NeedsNewer),
    level!("marker: bytes that are not the marker form", Damage),
    level!("descriptor, block or footer: an unknown version, magic or flag bit", NeedsNewer),
    level!("descriptor, block or footer: a reserved byte that is not zero", Damage),
    level!("top block or index block: bytes after the known content", Skip),
    level!("data file: a row of an unknown kind", Keep),
    level!("row value: an unknown JSON member", Skip),
    level!("record, schema, replay stamp or key work row: an unknown JSON member", Keep),
    level!("home file (registry, grants, cloud, receipt, upgrade, sync state): an unknown JSON member", Skip),
];

/// What the bytes of a `layout` marker say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    /// The layout this build reads and writes ([`crate::versions::LAYOUT_VERSION`]).
    Known,
    /// Another layout number: the store needs another LastDB. Not damage.
    Other(u64),
    /// Not the marker form: damage.
    Damaged,
}

/// Read a `layout` marker. The form is [`crate::versions::LAYOUT_NAME`], one space, a decimal
/// number with no leading zero, one line feed, and nothing else.
#[must_use]
pub fn read_layout(bytes: &[u8]) -> Layout {
    let Some(rest) = bytes
        .strip_prefix(crate::versions::LAYOUT_NAME.as_bytes())
        .and_then(|rest| rest.strip_prefix(b" "))
        .and_then(|rest| rest.strip_suffix(b"\n"))
    else {
        return Layout::Damaged;
    };
    let digits_only = !rest.is_empty() && rest.iter().all(u8::is_ascii_digit);
    if !digits_only || rest.first() == Some(&b'0') || rest.len() > 19 {
        return Layout::Damaged;
    }
    let number = rest
        .iter()
        .fold(0u64, |number, digit| number * 10 + u64::from(digit - b'0'));
    if number == u64::from(crate::versions::LAYOUT_VERSION) {
        Layout::Known
    } else {
        Layout::Other(number)
    }
}

/// The manifest section of this module.
#[cfg(feature = "schema")]
#[must_use]
pub(crate) fn manifest_section() -> serde_json::Value {
    let rows: Vec<serde_json::Value> = ROW_KINDS
        .iter()
        .map(|kind| {
            serde_json::json!({
                "collection": kind.collection,
                "at": kind.at,
                "prefix": kind.prefix.concat(),
                "group": kind.group.name(),
            })
        })
        .collect();
    let levels: Vec<serde_json::Value> = LEVELS
        .iter()
        .map(|level| serde_json::json!({ "level": level.level, "unknown": level.unknown.name() }))
        .collect();
    serde_json::json!({ "row_kinds": rows, "unknown": levels })
}
