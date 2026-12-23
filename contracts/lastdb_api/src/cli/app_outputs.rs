//! `lastdb app` CLI `--json` outputs that embed a whole document of another contract: `status`,
//! `upgrade`, `publish --check`, `publish --dry-run`, `review` and `show`.
//!
//! This crate depends on nothing but serde, so the embedded documents are type parameters:
//! the CLI fills them with the types of `contracts/disk_format` (install receipts) and
//! `contracts/lastdb_cloud_api` (signed registry documents), and the owner OpenAPI generator
//! fills them with the same types, so `lastdb-owner-api.openapi.json` holds the full closed
//! schema of each output under the name the frozen command list gives it. No field is
//! restated. Every object refuses an unknown member.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::cli::app_local::AppSkillJson;
use crate::local::InstallPlan;
use crate::schema_parts::SchemaFieldValueType;

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// One row of `lastdb app status --json`: an installed app, or an app with no readable receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "StatusRow"))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum StatusRow<Receipt> {
    Installed(StatusRowInstalled<Receipt>),
    NotInstalled(StatusRowNotInstalled),
}

/// An installed app in `lastdb app status --json`. Fields are in sorted order, the key order
/// of the output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "StatusRowInstalled"))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusRowInstalled<Receipt> {
    /// Where the app's `current` link points; null when it cannot be read.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub active_release: Option<PathBuf>,
    pub app: String,
    /// The commit of the installed release.
    pub installed_release: String,
    /// Where the app's `previous` link points; null when there is none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub prior_release: Option<PathBuf>,
    /// Why the probe failed; null when it passed.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub probe: Option<String>,
    /// The install receipt, with private list locators redacted.
    pub receipt: Receipt,
    /// `current`, `inactive` or `red`.
    pub state: String,
}

/// An app with no readable receipt in `lastdb app status --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusRowNotInstalled {
    pub app: String,
    pub error: String,
    /// `not_installed`.
    pub state: String,
}

/// One row of `lastdb app upgrade --json`: the app's receipt after the upgrade, or its error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "UpgradeRow"))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum UpgradeRow<Receipt, Revocation> {
    Receipt(UpgradeRowReceipt<Receipt, Revocation>),
    Error(UpgradeRowError),
}

/// An app that has a receipt after `lastdb app upgrade`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "UpgradeRowReceipt"))]
#[serde(bound(deserialize = "Receipt: Deserialize<'de>, Revocation: Deserialize<'de>"))]
pub struct UpgradeRowReceipt<Receipt, Revocation> {
    pub app: String,
    /// Null for a current app that has no receipt.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<Receipt>"))]
    pub receipt: Option<Receipt>,
    /// The signed revocation that made the node leave a release; absent when none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revocation: Option<Revocation>,
    /// `current`, `rolled_back` or `deactivated`.
    pub state: String,
    /// The dependency that could not be met; absent when none.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub unsatisfied_dependency: Option<String>,
}

/// An app whose upgrade failed in `lastdb app upgrade --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UpgradeRowError {
    pub app: String,
    pub error: String,
    /// `unlisted`, `blocked` or `red`.
    pub state: String,
}

/// The outcome of one stage of a publish.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum PublishCheckStatus {
    Pass,
    Fail,
    Skip,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

impl PublishCheckStatus {
    /// The wire word.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Skip => "skip",
            Self::Unknown => "unknown",
        }
    }
}

/// One stage of a publish. Fields are in sorted order, the key order of the output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PublishCheckStep {
    pub detail: String,
    pub name: String,
    pub status: PublishCheckStatus,
}

/// What `lastdb app publish --check --json` prints. `Listing` is the signed listing
/// statement. Fields are in sorted order, the key order of the output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "PublishCheckSummary"))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PublishCheckSummary<Listing> {
    pub checks: Vec<PublishCheckStep>,
    /// The exact canonical listing that was signed; null when planning failed.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<Listing>"))]
    pub listing: Option<Listing>,
    /// The same listing as the canonical JSON text that was signed; empty when planning failed.
    pub listing_canonical: String,
    pub ok: bool,
    pub publisher_sig: String,
    /// Always false: a check sends nothing.
    pub sent: crate::tags::ConstFalse,
    pub tarball_sig: String,
}

/// The local publish preview step that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum PreviewStage {
    Declaration,
    InstallPlan,
    Tarball,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

impl PreviewStage {
    /// Stage label used in the CLI diagnostic.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Declaration => "declaration",
            Self::InstallPlan => "install_plan",
            Self::Tarball => "tarball",
            Self::Unknown => "unknown",
        }
    }
}

/// Failure printed by `lastdb app publish --dry-run --json` before a nonzero exit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PreviewFailed {
    pub error: String,
    pub ok: crate::tags::ConstFalse,
    pub stage: PreviewStage,
}

/// The source tarball of a publish preview.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PreviewTarball {
    /// Size in bytes.
    pub size: u64,
    pub tarball_sha256: String,
}

/// What `lastdb app publish --dry-run --json` prints when every stage passes. `Listing` is
/// the publish request that would be sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "PreviewSummary"))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PreviewSummary<Listing> {
    pub ok: crate::tags::ConstTrue,
    pub node_checked: bool,
    pub listing: Listing,
    pub skills: Vec<AppSkillJson>,
    pub tarball: PreviewTarball,
    pub install: InstallPlan,
}

/// What a finding of `lastdb app review` is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum AdviceKind {
    CanonicalMatch,
    SameNameDifferentMeaning,
    NearMatch,
    Abbreviation,
    MissingType,
    SuggestedClassification,
    SimilarSchema,
    /// A widely used non-canonical name; never auto-promoted.
    PromotionCandidate,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// A data classification label of a canonical vocabulary field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AdviceClassification {
    /// Sensitivity level: `0` (Public) through `4` (Highly Restricted).
    pub sensitivity_level: u8,
    /// Data domain tag identifying the type of data (e.g. `"financial"`, `"identity"`).
    pub data_domain: String,
}

/// The signed registry listing behind a catalog suggestion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaProvenance {
    pub app_id: String,
    pub schema_name: String,
    pub identity_hash: String,
    pub source: String,
    pub sha: String,
    pub channel: String,
    pub api_version: u32,
    /// The app contract version. Older output has only `api_version`.
    #[serde(
        default,
        deserialize_with = "crate::some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub app_api_version: Option<u32>,
}

/// Catalog facts behind a finding. Every member is optional. `RankLinks` is the link count
/// row of the signed rank document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AdviceEvidence"))]
#[serde(bound(deserialize = "RankLinks: Deserialize<'de>"))]
pub struct AdviceEvidence<RankLinks> {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub canonical_field_hash: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub suggested_name: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldValueType"))]
    pub suggested_type: Option<SchemaFieldValueType>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "AdviceClassification"))]
    pub suggested_classification: Option<AdviceClassification>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaProvenance"))]
    pub schema: Option<SchemaProvenance>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub rank_score: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "RankLinks"))]
    pub rank_links: Option<RankLinks>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<String>"))]
    pub rank_apps: Option<Vec<String>>,
}

impl<RankLinks> Default for AdviceEvidence<RankLinks> {
    fn default() -> Self {
        Self {
            canonical_field_hash: None,
            suggested_name: None,
            suggested_type: None,
            suggested_classification: None,
            schema: None,
            rank_score: None,
            rank_links: None,
            rank_apps: None,
        }
    }
}

/// One suggestion of `lastdb app review`. No finding blocks anything.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AdviceFinding"))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AdviceFinding<RankLinks> {
    pub kind: AdviceKind,
    /// The field the finding is about; null for a schema-level finding.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub field: Option<String>,
    pub message: String,
    pub evidence: AdviceEvidence<RankLinks>,
}

/// One schema's findings in `lastdb app review --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "SchemaFindings"))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaFindings<RankLinks> {
    pub schema: String,
    pub findings: Vec<AdviceFinding<RankLinks>>,
}

/// What `lastdb app show --json` prints: the owner's registry documents as the registry sent
/// them. Fields are in sorted order, the key order of the output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AppShowSummary"))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppShowSummary<Interface, Rotation, Revocation, Tarball> {
    pub account: String,
    pub app_id: String,
    pub audience: String,
    /// The registry environment, `prod` or `dev`.
    pub environment: String,
    /// The saved private list locator; null when none is saved.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub index: Option<String>,
    pub interfaces: Vec<Interface>,
    pub key_rotations: Vec<Rotation>,
    /// The private list URL; absent when the list is public or the environment is unknown.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub list_url: Option<String>,
    pub publisher_key: String,
    pub revocations: Vec<Revocation>,
    pub saved: bool,
    pub source: String,
    pub status: String,
    pub tarballs: Vec<Tarball>,
}
