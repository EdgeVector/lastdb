//! `lastdb` CLI `--json` outputs: cloud commands (`cloud connect`, `cloud payment`,
//! `cloud restore`, `admin backup init` and `admin backup recover-credentials-home`).

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `schema` of [`CloudBackupInitJson`].
pub const BACKUP_INIT_SCHEMA: &str = "lastdb.native-backup-init.v1";
/// `schema` of [`CloudConnectJson`].
pub const CLOUD_CONNECT_SCHEMA: &str = "lastdb.native-backup-connect.v1";
/// `schema` of [`CloudCredentialsRecoveryJson`].
pub const CREDENTIALS_RECOVERY_SCHEMA: &str = "lastdb.credentials-recovery.v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudDatabasesJson {
    pub account_id: String,
    pub databases: Vec<CloudDatabaseJson>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudDatabaseJson {
    pub database_id: String,
    pub name: String,
    pub state: String,
    pub delete_after_ms: u64,
    pub billing_after_ms: u64,
}

/// `lastdb cloud payment status --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudPaymentStatusJson {
    pub account_id: String,
    pub environment: String,
    pub configured: bool,
    /// The subscription status LastDB Cloud reports.
    pub status: String,
    pub can_checkout: bool,
    pub can_manage: bool,
    pub review_required: bool,
    #[serde(default)]
    pub payment_failed: bool,
    /// Public recovery instructions while sync is paused for nonpayment.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub payment_help_url: Option<String>,
    #[serde(default)]
    pub billing_after_ms: u64,
}

/// `lastdb cloud payment checkout --json` and `lastdb cloud payment portal --json`: the hosted
/// Stripe URL to open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudPaymentUrlJson {
    /// The account of the saved credentials; null when they name none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub account_id: Option<String>,
    pub environment: String,
    pub url: String,
    /// The Origin App credited by a checkout. Absent on the portal and on a checkout without one.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub origin_app: Option<String>,
}

/// `lastdb admin backup init --json`: a fresh home with a new identity and its recovery phrase
/// file. Nothing secret is printed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudBackupInitJson {
    /// Always [`BACKUP_INIT_SCHEMA`].
    pub schema: String,
    pub environment: String,
    pub account_id: String,
    pub home: String,
    pub recovery_phrase_file: String,
    pub cloud_sync_off: bool,
    pub local_store_opened: bool,
    pub network_request: bool,
    pub identity_seed_output: bool,
    pub recovery_phrase_output: bool,
}

/// `lastdb cloud connect --json`: this home is enrolled and its credentials are saved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudConnectJson {
    /// Always [`CLOUD_CONNECT_SCHEMA`].
    pub schema: String,
    pub environment: String,
    pub account_id: String,
    pub home: String,
    pub credential_file: String,
    pub cloud_sync_off: bool,
    pub local_store_opened: bool,
    pub local_store_read_only: bool,
    pub database_writer_opened: bool,
    pub registration_attempted: bool,
    pub credentials_saved: bool,
    pub api_key_output: bool,
    pub restored_home: bool,
    pub automatic_backup_enabled: bool,
    /// Present (and true) only when the running daemon must restart to capture writes.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub restart_required: Option<bool>,
    /// Prod only: the subscription status, when LastDB Cloud answered the status request.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub subscription_status: Option<String>,
    /// Prod only: whether prod cloud writes wait for a payment.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub payment_required: Option<bool>,
    /// Prod only: the command to run next, when a payment is required.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub next_step: Option<String>,
}

/// `lastdb cloud connect --existing --json`: an existing account's API key is saved on this home.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudConnectExistingJson {
    pub environment: String,
    pub account_id: String,
    pub credentials_saved: bool,
    pub registration_attempted: bool,
    pub automatic_backup_enabled: bool,
    /// Present (and true) only when the running daemon must restart to capture writes.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub restart_required: Option<bool>,
    /// Prod only: the subscription status, when LastDB Cloud answered the status request.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub subscription_status: Option<String>,
    /// Prod only: whether prod cloud writes wait for a payment.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub payment_required: Option<bool>,
    /// Prod only: the command to run next, when a payment is required.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub next_step: Option<String>,
}

/// `lastdb cloud restore --json`: the databases restored into a new home.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudRestoreJson {
    pub databases: Vec<CloudRestoredDatabase>,
    /// The peak resident memory of the restore, where the system reports it; null elsewhere.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub peak_memory_bytes: Option<u64>,
    pub destination: String,
}

/// One database of [`CloudRestoreJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudRestoredDatabase {
    pub database: String,
    /// Device streams read, not counting the creation stream.
    pub devices: u64,
    /// The highest sequence number applied.
    pub through: u64,
    /// Entries applied.
    pub replayed: u64,
    /// The snapshot installed first; null when the relay held none.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<CloudRestoredSnapshot>"))]
    pub snapshot: Option<CloudRestoredSnapshot>,
}

/// The snapshot of a [`CloudRestoredDatabase`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudRestoredSnapshot {
    pub seq: u64,
    pub files: u64,
    pub bytes: u64,
    pub streams: u64,
    pub download_ms: u64,
}

/// `lastdb admin backup recover-credentials-home --json`: a credentials-only home. Nothing
/// secret is printed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CloudCredentialsRecoveryJson {
    /// Always [`CREDENTIALS_RECOVERY_SCHEMA`].
    pub schema: String,
    pub environment: String,
    pub account_id: String,
    pub stream: String,
    pub credentials_only: bool,
    pub cloud_sync_off: bool,
    pub data_directory_created: bool,
    pub local_store_opened: bool,
    pub api_key_output: bool,
    pub identity_seed_output: bool,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<CloudDatabasesJson>();
    let _ = generator.subschema_for::<CloudPaymentStatusJson>();
    let _ = generator.subschema_for::<CloudPaymentUrlJson>();
    let _ = generator.subschema_for::<CloudBackupInitJson>();
    let _ = generator.subschema_for::<CloudConnectJson>();
    let _ = generator.subschema_for::<CloudConnectExistingJson>();
    let _ = generator.subschema_for::<CloudRestoreJson>();
    let _ = generator.subschema_for::<CloudCredentialsRecoveryJson>();
}
