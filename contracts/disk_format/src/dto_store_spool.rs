//! Canonical on-disk KV row DTOs for the spool (`accepted_entries`, `accepted_state`),
//! author clocks, change feeds, local author, replay heads, and schema retention policies.
//!
//! All types here are re-exported from [`crate::dto_store`].

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::dto_store::StreamId;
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
    pub stream: String,
    pub signer: String,
    pub seq: u64,
    pub spool_through: u64,
}

/// Spool durable state row stored under `accepted_state/state` (`version = 2`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SpoolStateRow {
    pub version: u16,
    pub opened_head: u64,
    pub acked: u64,
    pub snapshot_required: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SpoolUploadCheckpointRow"))]
    pub upload: Option<SpoolUploadCheckpointRow>,
}

/// JSON header prefixed to each `accepted_entries/<seq:020>` value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SpoolEntryMetaRow {
    pub seq: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub file_sha256: Option<String>,
    pub file_bytes: u64,
    /// Sealed bytes of extra transfer blobs (`{seq}.cNNNN.bin`) for a chunked file.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub extra_bytes: u64,
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

impl SpoolEntryMetaRow {
    /// Bytes this entry holds in the spool: the signed entry, primary file, and extras.
    #[must_use]
    pub fn weight(&self, signed_bytes: usize) -> u64 {
        (signed_bytes as u64)
            .saturating_add(self.file_bytes)
            .saturating_add(self.extra_bytes)
    }
}

pub use crate::dto_store_accepted::{
    accepted_kind, accepted_member, AcceptedBodyRow, AcceptedFileSectionRow,
    AcceptedInlineSectionRow,
};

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
    pub time_ms: u64,
    pub paused: bool,
}

/// Origin of a [`SchemaRetentionPolicyRow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RetentionSourceRow {
    Operator,
    Manifest,
}

read_stored_enum!(RetentionSourceRow, "retention source", {
    "operator" => Operator,
    "manifest" => Manifest,
});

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
    pub ttl_ms: u64,
    pub source: RetentionSourceRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub overridden_manifest_ttl_ms: Option<u64>,
    pub hash_partitions: Vec<String>,
}

impl SchemaRetentionPolicyRow {
    /// Construct an operator-supplied retention policy.
    #[must_use]
    pub fn operator(ttl_ms: u64, hash_partitions: Vec<String>) -> Self {
        Self {
            ttl_ms,
            source: RetentionSourceRow::Operator,
            overridden_manifest_ttl_ms: None,
            hash_partitions,
        }
    }

    /// Construct a manifest-declared retention policy.
    #[must_use]
    pub fn manifest(ttl_ms: u64) -> Self {
        Self {
            ttl_ms,
            source: RetentionSourceRow::Manifest,
            overridden_manifest_ttl_ms: None,
            hash_partitions: Vec::new(),
        }
    }

    /// Construct an operator override preserving any prior manifest TTL.
    #[must_use]
    pub fn operator_over(
        previous: Option<&Self>,
        ttl_ms: u64,
        mut hash_partitions: Vec<String>,
    ) -> Self {
        hash_partitions.sort();
        hash_partitions.dedup();
        Self {
            ttl_ms,
            source: RetentionSourceRow::Operator,
            overridden_manifest_ttl_ms: previous.and_then(Self::manifest_ttl_ms),
            hash_partitions,
        }
    }

    /// Restore the underlying manifest policy when an operator override is cleared.
    #[must_use]
    pub fn after_operator_clear(previous: Option<&Self>) -> Option<Self> {
        previous
            .filter(|p| p.source == RetentionSourceRow::Operator)
            .and_then(|p| p.overridden_manifest_ttl_ms)
            .map(Self::manifest)
    }

    /// Effective manifest TTL in milliseconds, if any.
    #[must_use]
    pub fn manifest_ttl_ms(&self) -> Option<u64> {
        match self.source {
            RetentionSourceRow::Manifest => Some(self.ttl_ms),
            RetentionSourceRow::Operator => self.overridden_manifest_ttl_ms,
        }
    }
}
