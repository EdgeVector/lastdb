//! Canonical on-disk KV row DTOs for the spool (`accepted_entries`, `accepted_state`),
//! author clocks, change feeds, local author, replay heads, and schema retention policies.
//!
//! All types here are re-exported from [`crate::dto_store`].

use std::borrow::Cow;
use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::dto_store::{FileMarkerRow, KeyValueRow, StreamId};
use crate::versions::MAX_ORDERING_MS;

const NANOS_PER_MILLI: u64 = 1_000_000;

/// Monotonic author clock row stored under `metadata/mutation_author_clock:<stream>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AuthorClockRow {
    pub physical_nanos: u64,
    pub logical_counter: u64,
}

impl AuthorClockRow {
    /// Reserve `count` nanosecond timestamps at or above `now_nanos`.
    pub fn advance_local_batch(
        &mut self,
        now_nanos: u64,
        count: usize,
    ) -> Option<(std::ops::RangeInclusive<u64>, u64)> {
        let add = u64::try_from(count.checked_sub(1)?).ok()?;
        let counter = self.logical_counter.checked_add(1)?;
        let first = self.physical_nanos.max(now_nanos);
        let last = first.checked_add(add)?;
        self.physical_nanos = last;
        self.logical_counter = counter;
        Some((first..=last, counter))
    }

    /// Reserve `count` timestamps, one millisecond apart, strictly above prior values.
    pub fn advance_local_batch_spaced(
        &mut self,
        now_nanos: u64,
        count: usize,
    ) -> Option<(u64, u64)> {
        let add = u64::try_from(count.checked_sub(1)?)
            .ok()?
            .checked_mul(NANOS_PER_MILLI)?;
        let counter = self.logical_counter.checked_add(1)?;
        let after = (self.physical_nanos / NANOS_PER_MILLI)
            .checked_add(1)?
            .checked_mul(NANOS_PER_MILLI)?;
        let first = after.max(now_nanos);
        let last = first.checked_add(add)?;
        if last / NANOS_PER_MILLI >= MAX_ORDERING_MS {
            return None;
        }
        self.physical_nanos = last;
        self.logical_counter = counter;
        Some((first, counter))
    }

    /// Ensure the next spaced local write sits strictly above `prev_order_ms`.
    pub fn floor_above_order(&mut self, prev_order_ms: u64) -> Option<()> {
        if prev_order_ms.checked_add(1)? >= MAX_ORDERING_MS {
            return None;
        }
        let prev_nanos = prev_order_ms.checked_mul(NANOS_PER_MILLI)?;
        self.physical_nanos = self.physical_nanos.max(prev_nanos);
        Some(())
    }

    /// Raise this clock to at least a remote peer's physical/logical timestamp.
    pub fn observe_remote(&mut self, physical_nanos: u64, logical_counter: u64) {
        self.physical_nanos = self.physical_nanos.max(physical_nanos);
        self.logical_counter = self.logical_counter.max(logical_counter);
    }
}

/// Change feed entry stored under `metadata/changes:<stream>:<seq>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ChangeFeedRow {
    pub s: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub h: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub r: Option<String>,
    pub d: bool,
}

/// Cloud upload scope embedded in [`SpoolUploadCheckpointRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct CloudScopeRow {
    pub account_id: String,
    pub account_generation: String,
}

/// Confirmed upload checkpoint inside [`SpoolStateRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SpoolUploadCheckpointRow {
    pub scope: CloudScopeRow,
    pub environment: String,
    pub database_id: String,
    pub device_id: String,
    pub writer_key: String,
    pub writer_seq: u64,
    pub spool_through: u64,
}

/// Spool durable state row stored under `accepted_state/state` (`version = 2`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SpoolStateRow {
    pub version: u16,
    pub opened_frontier: u64,
    pub acked: u64,
    pub snapshot_required: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SpoolUploadCheckpointRow"))]
    pub upload: Option<SpoolUploadCheckpointRow>,
}

/// JSON header prefixed to each `accepted_entries/<sequence:020>` value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SpoolEntryMetaRow {
    pub sequence: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub file_sha256: Option<String>,
    pub file_bytes: u64,
}

impl SpoolEntryMetaRow {
    /// Bytes this entry holds in the spool: the signed entry and its sealed file.
    #[must_use]
    pub fn weight(&self, signed_bytes: usize) -> u64 {
        (signed_bytes as u64).saturating_add(self.file_bytes)
    }
}

/// File attachment section inside [`AcceptedBodyRow`]. A member this build does not know is
/// read past, as in the body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AcceptedFileSectionRow<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sealed_sha256: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_type: Option<Cow<'a, str>>,
    pub cleared: bool,
}

/// Inline attachment section inside [`AcceptedBodyRow`]. A member this build does not know is
/// read past, as in the body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AcceptedInlineSectionRow<'a> {
    pub cleared: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marker: Option<Cow<'a, FileMarkerRow>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Cow<'a, str>>,
}

/// The values of [`AcceptedBodyRow::kind`]: the one definition of the content kinds. The
/// writer of a body and its reader both name a kind from here.
pub mod accepted_kind {
    /// A schema change.
    pub const SCHEMA: &str = "schema";
    /// A record write with no file.
    pub const RECORD: &str = "record";
    /// A record write that names a file.
    pub const FILE: &str = "file";
    /// A record write that carries an inline file.
    pub const INLINE: &str = "inline";
    /// Every kind this build writes and applies.
    pub const ALL: [&str; 4] = [SCHEMA, RECORD, FILE, INLINE];

    /// True when `kind` is one this build applies. A body of another kind is not damage: a
    /// newer LastDB wrote it, and the stream that holds it waits for a build that knows it.
    #[must_use]
    pub fn known(kind: &str) -> bool {
        ALL.contains(&kind)
    }
}

/// The members of [`AcceptedBodyRow`] this build reads: the names a `crit` list may hold and
/// still be understood.
pub mod accepted_member {
    /// Every member this build reads.
    pub const ALL: [&str; 13] = [
        "version",
        "mutation_id",
        "kind",
        "crit",
        "schema",
        "action",
        "key",
        "fields",
        "file",
        "inline_file",
        "definition_id",
        "definition",
        "contribution",
    ];

    /// True when this build reads the member `name`.
    #[must_use]
    pub fn known(name: &str) -> bool {
        ALL.contains(&name)
    }
}

/// Canonical plaintext body sealed inside each signed log entry (`version = 1`).
///
/// A reader takes `version`, `kind` and `crit` first, before any other member:
///
/// - A `version` above [`crate::versions::ACCEPTED_BODY_VERSION`] needs a newer LastDB. It is
///   not damage: the entry is not applied, and its stream waits for a build that reads it.
/// - A `kind` this build does not know ([`accepted_kind`]) is read the same way.
/// - `crit` lists the members a reader must understand to apply the body. A name in it that
///   this build does not read ([`accepted_member`]) is read the same way. A writer lists a new
///   member here when applying the body without it would be wrong.
///
/// Every other member is open: a member this build does not know is read past and the entry is
/// applied. The member is not lost: it stays in the signed frame, whose exact bytes every
/// holder keeps and passes on.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AcceptedBodyRow<'a> {
    pub version: u16,
    pub mutation_id: Cow<'a, str>,
    pub kind: Cow<'a, str>,
    /// The members a reader must understand to apply the body. Empty in every body this build
    /// writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crit: Vec<Cow<'a, str>>,
    pub schema: Cow<'a, str>,
    pub action: Cow<'a, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<Cow<'a, KeyValueRow>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<Cow<'a, BTreeMap<String, Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<AcceptedFileSectionRow<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inline_file: Option<AcceptedInlineSectionRow<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition_id: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<Value>,
}

/// Stream progress embedded in [`LocalAuthorRow`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct StreamProgressRow {
    pub applied_through: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub applied_through_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub uploaded_through: Option<u64>,
}

impl StreamProgressRow {
    /// Validate that `applied_through` and `applied_through_ms` are present together.
    pub fn validate(&self) -> Result<(), crate::dto_store::PortableMutationError> {
        if (self.applied_through != 0) != self.applied_through_ms.is_some() {
            return Err(crate::dto_store::PortableMutationError::Invalid(
                "an applied position and its timestamp must be present together",
            ));
        }
        Ok(())
    }
}

/// Local portable author row stored under `metadata/portable-local-author`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct LocalAuthorRow {
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub stream: StreamId,
    pub progress: StreamProgressRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub clock_floor_ms: Option<u64>,
}

/// Replay stream head row stored under `metadata/signed-replay-head:<stream>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReplayStreamHeadRow {
    pub seq: u64,
    pub hash: String,
    pub order: u64,
    pub frozen: bool,
}

/// Origin of a [`SchemaRetentionPolicyRow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RetentionSourceRow {
    Operator,
    Manifest,
}

impl RetentionSourceRow {
    /// Wire/display string for this retention policy source.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Manifest => "manifest",
        }
    }
}

/// Schema retention policy row stored under `schema_states/\0retention_policy\0<schema>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRetentionPolicyRow {
    pub ttl_seconds: u64,
    pub source: RetentionSourceRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub overridden_manifest_ttl_seconds: Option<u64>,
    pub hash_partitions: Vec<String>,
}

impl SchemaRetentionPolicyRow {
    /// Construct an operator-supplied retention policy.
    #[must_use]
    pub fn operator(ttl_seconds: u64, hash_partitions: Vec<String>) -> Self {
        Self {
            ttl_seconds,
            source: RetentionSourceRow::Operator,
            overridden_manifest_ttl_seconds: None,
            hash_partitions,
        }
    }

    /// Construct a manifest-declared retention policy.
    #[must_use]
    pub fn manifest(ttl_seconds: u64) -> Self {
        Self {
            ttl_seconds,
            source: RetentionSourceRow::Manifest,
            overridden_manifest_ttl_seconds: None,
            hash_partitions: Vec::new(),
        }
    }

    /// Construct an operator override preserving any prior manifest TTL.
    #[must_use]
    pub fn operator_over(
        previous: Option<&Self>,
        ttl_seconds: u64,
        mut hash_partitions: Vec<String>,
    ) -> Self {
        hash_partitions.sort();
        hash_partitions.dedup();
        Self {
            ttl_seconds,
            source: RetentionSourceRow::Operator,
            overridden_manifest_ttl_seconds: previous.and_then(Self::manifest_ttl_seconds),
            hash_partitions,
        }
    }

    /// Restore the underlying manifest policy when an operator override is cleared.
    #[must_use]
    pub fn after_operator_clear(previous: Option<&Self>) -> Option<Self> {
        previous
            .filter(|p| p.source == RetentionSourceRow::Operator)
            .and_then(|p| p.overridden_manifest_ttl_seconds)
            .map(Self::manifest)
    }

    /// Effective manifest TTL in seconds, if any.
    #[must_use]
    pub fn manifest_ttl_seconds(&self) -> Option<u64> {
        match self.source {
            RetentionSourceRow::Manifest => Some(self.ttl_seconds),
            RetentionSourceRow::Operator => self.overridden_manifest_ttl_seconds,
        }
    }
}
