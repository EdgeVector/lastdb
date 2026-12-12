//! What one LastDB program passes to another during `lastdb upgrade`.
//!
//! Each build talks only to its own daemon, through its own contract. The program of the
//! running build checks and drains its daemon and writes an [`UpgradeHandoff`]; the program
//! of the new build starts from it and checks its own daemon against it. A rollback asks the
//! old program again. The program that runs `lastdb upgrade` only moves files and services.
//!
//! Every program prints one [`UpgradeStepReply`] line on stdout for each step. All of them
//! must speak the same [`crate::versions::UPGRADE_HANDOFF_VERSION`]: a change to any type here
//! bumps it, and a move between two handoff versions is a one-time move made by the older
//! build's own `lastdb upgrade`.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// `lastdb upgrade step probe`: the handoff version and the build of this program.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeProbe {
    pub handoff_version: u32,
    pub build: String,
}

/// The state of the old daemon after the drain, written by the old program.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeHandoff {
    pub handoff_version: u32,
    /// The build the old daemon reported.
    pub build: String,
    pub pid: u32,
    pub start_ts: u64,
    pub user_hash: String,
    /// One record of the largest schema, read after the drain. `None` when the home holds no record.
    pub sample: Option<UpgradeSample>,
    /// The `acked` of the default database the new daemon must reach, when cloud sync is current.
    pub ack_target: Option<u64>,
    /// The spool head of each other synced database, which its `acked` must reach.
    pub database_ack_targets: Vec<UpgradeAckTarget>,
    /// What each installed app could do on the old build.
    pub apps: Vec<UpgradeApp>,
}

/// The sample record: its key and the digest of [`UpgradeRecordStored`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeSample {
    pub schema: String,
    pub hash: String,
    pub range: Option<String>,
    /// Lower-case hex SHA-256 of the JSON of [`UpgradeRecordStored`].
    pub record_digest: String,
}

/// The stored part of a record, hashed for [`UpgradeSample::record_digest`]: what a write
/// changes, not the shape of a read reply. Members serialize in sorted order and `record` is
/// a sorted map, so both builds hash the same bytes for the same record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeRecordStored {
    pub hash: Option<String>,
    pub range: Option<String>,
    pub record: BTreeMap<String, serde_json::Value>,
    pub revision: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeAckTarget {
    pub database: String,
    pub acked: u64,
}

/// One installed app: the reads through a declared key that the old build served, and
/// whether its own probe passed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeApp {
    pub app: String,
    pub served: Vec<UpgradeKeyRead>,
    pub probe_ok: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeKeyRead {
    pub schema: String,
    pub key: String,
    pub sorted: bool,
    pub hash: String,
}

/// The one stdout line of a step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpgradeStepReply {
    pub handoff_version: u32,
    /// `ok`, or the step that failed: `preflight`, `drain`, `verify`, `apps` or `soak`.
    pub step: String,
    pub ok: bool,
    pub message: String,
    /// The pid of the daemon the step checked.
    pub pid: Option<u32>,
    /// From `step before` when `ok`.
    pub handoff: Option<UpgradeHandoff>,
    /// From `step before` when the drain was refused: whether the daemon may hold writes.
    pub may_hold: bool,
}
