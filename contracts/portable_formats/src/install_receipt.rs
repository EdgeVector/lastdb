//! The install receipt: `<apps_root>/<app_id>/versions/<sha>-<ts>/lastdb-app-install.json`.
//!
//! `lastdb app install` writes one receipt for each installed version of an app. The node
//! reads it to run, verify, upgrade and roll back the app, the owner API returns it, and an
//! app may read its own receipt (or a dependency's) from `<apps_root>/<app_id>/current/`.
//! So the receipt is a contract of its own, not a row of the home format: the disk manifest
//! names this type as a foreign value.
//!
//! - `version` is the receipt version ([`RECEIPT_VERSION`]). A higher version is [`TooNew`].
//! - A reader ignores a member it does not know, in the receipt and in its listing.
//! - `trust` and `channel` are closed sets with an `unknown` value for one a newer LastDB
//!   writes; a reader treats an unknown trust as untrusted.
//! - Times are milliseconds since the epoch (`installed_at_ms`). The embedded `listing` is
//!   the publisher-signed registry listing, kept in its signed shape (its `published_at` is
//!   the RFC 3339 text the publisher signed).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::TooNew;

/// The receipt version this build writes and reads.
pub const RECEIPT_VERSION: u32 = 1;

/// The file name of a receipt in an installed version directory.
pub const RECEIPT_FILE: &str = "lastdb-app-install.json";

/// One installed version of an app.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct InstallReceipt {
    /// The receipt version ([`RECEIPT_VERSION`]).
    pub version: u32,
    pub app_id: String,
    /// The source commit of the installed version.
    pub sha: String,
    /// The app's own version, as the listing names it.
    pub app_version: String,
    // Explicit name outside the publisher-signed bytes. Original receipts
    // still carry the same value under listing.api_version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub app_api_version: Option<u32>,
    pub channel: InstallChannel,
    /// The registry index the app came from (a private index is a `private:` locator).
    pub index: String,
    pub trust: InstallTrust,
    /// The id of the registry list key that `trust` names. Absent for a local checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_key: Option<String>,
    /// The publisher key of the listing. `owner` is the preferred name of the same value.
    pub publisher: String,
    /// The publisher key of the listing (the same value as `publisher`, under its preferred
    /// name). Output of the owner API and the `lastdb app` commands fills it; a receipt file on
    /// disk may lack it, so read `publisher` when it is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// The hash of the install steps and access the person consented to.
    pub consent_hash: String,
    /// Installed but not started (a rejected or held version).
    pub inactive: bool,
    /// When this version was installed, in milliseconds since the epoch.
    pub installed_at_ms: u64,
    /// The publisher-signed listing this version installed.
    pub listing: InstallListing,
}

/// The registry channel of an installed app.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum InstallChannel {
    Stable,
    Next,
    /// A channel a newer LastDB wrote.
    #[serde(other)]
    Unknown,
}

impl InstallChannel {
    /// The channel of a listing's channel name.
    #[must_use]
    pub fn from_name(name: &str) -> Self {
        match name {
            "stable" => Self::Stable,
            "next" => Self::Next,
            _ => Self::Unknown,
        }
    }

    /// The channel name, as a listing writes it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Next => "next",
            Self::Unknown => "unknown",
        }
    }
}

/// What vouched for an installed app.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum InstallTrust {
    /// The registry list key compiled into this build.
    Pinned,
    /// A list key given with `--trust-key`.
    Flag,
    /// A list key given in `LASTDB_REGISTRY_TRUST_KEY` (debug builds only).
    Env,
    /// A local checkout the owner installed from disk; nothing signed it.
    LocalCheckout,
    /// A trust a newer LastDB wrote. A reader treats it as untrusted.
    #[serde(other)]
    Unknown,
}

const ENV_TAG: &str = "env:LASTDB_REGISTRY_TRUST_KEY:";

/// The trust label of the node's registry code (`pinned:<key id>`, `flag:<key id>`,
/// `env:LASTDB_REGISTRY_TRUST_KEY:<key id>`, `local-checkout`), split into the receipt's
/// `trust` and `trust_key`, and back.
impl InstallTrust {
    /// The trust and key id of a label.
    #[must_use]
    pub fn from_label(label: &str) -> (Self, Option<String>) {
        if label == "local-checkout" {
            return (Self::LocalCheckout, None);
        }
        if let Some(key) = label.strip_prefix("pinned:") {
            return (Self::Pinned, Some(key.to_owned()));
        }
        if let Some(key) = label.strip_prefix(ENV_TAG) {
            return (Self::Env, Some(key.to_owned()));
        }
        if let Some(key) = label.strip_prefix("flag:") {
            return (Self::Flag, Some(key.to_owned()));
        }
        (Self::Unknown, None)
    }

    /// The label of a trust and its key id.
    #[must_use]
    pub fn label(self, key: Option<&str>) -> String {
        let key = key.unwrap_or_default();
        match self {
            Self::Pinned => format!("pinned:{key}"),
            Self::Flag => format!("flag:{key}"),
            Self::Env => format!("{ENV_TAG}{key}"),
            Self::LocalCheckout => "local-checkout".to_owned(),
            Self::Unknown => "unknown".to_owned(),
        }
    }
}

impl InstallReceipt {
    /// App interface in the signed listing, independent of the owner API.
    #[must_use]
    pub const fn app_api_version(&self) -> u32 {
        self.listing.api_version
    }

    /// The trust label (`pinned:<key id>`, …) the node's registry code compares.
    #[must_use]
    pub fn trust_label(&self) -> String {
        self.trust.label(self.trust_key.as_deref())
    }

    /// Whether the pinned registry key vouched for this version.
    #[must_use]
    pub fn is_pinned(&self) -> bool {
        self.trust == InstallTrust::Pinned
    }

    /// Whether this version is a local checkout.
    #[must_use]
    pub fn is_local_checkout(&self) -> bool {
        self.trust == InstallTrust::LocalCheckout
    }

    /// Read a receipt from its JSON bytes.
    ///
    /// # Errors
    ///
    /// [`ReceiptError::TooNew`] for a newer version, [`ReceiptError::Invalid`] otherwise.
    pub fn from_json(bytes: &[u8]) -> Result<Self, ReceiptError> {
        #[derive(Deserialize)]
        struct Version {
            version: u32,
        }
        let Version { version } =
            serde_json::from_slice(bytes).map_err(|_| ReceiptError::Invalid)?;
        if version > RECEIPT_VERSION {
            return Err(ReceiptError::TooNew(TooNew {
                what: "install receipt",
                version: u64::from(version),
            }));
        }
        if version != RECEIPT_VERSION {
            return Err(ReceiptError::Invalid);
        }
        let receipt: Self = serde_json::from_slice(bytes).map_err(|_| ReceiptError::Invalid)?;
        if receipt
            .app_api_version
            .is_some_and(|api| api != receipt.app_api_version())
        {
            return Err(ReceiptError::Invalid);
        }
        Ok(receipt)
    }
}

/// A receipt that cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReceiptError {
    #[error("install receipt is not valid")]
    Invalid,
    #[error(transparent)]
    TooNew(TooNew),
}

/// The publisher-signed registry listing, in the shape the publisher signed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct InstallListing {
    pub app_id: String,
    pub channel: String,
    pub app_version: String,
    pub source: String,
    pub sha: String,
    pub api_version: u32,
    pub lastdb_build: String,
    pub publisher_account: String,
    pub publisher_key: String,
    pub publisher_sig: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_delegation: Option<InstallPublisherDelegation>,
    pub status: String,
    pub published_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<InstallAccess>,
    /// App ids mapped to npm-compatible version ranges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependencies: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
}

/// The root-signed delegation of a listing's publisher key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct InstallPublisherDelegation {
    pub delegate_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    pub root_sig: String,
}

/// The signed access declaration of a listing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("additionalProperties" = true)))]
pub struct InstallAccess {
    pub read: InstallSchemaSet,
    pub write: InstallSchemaSet,
    pub extensions: Vec<String>,
}

/// A schema set: schema names mapped to their reason, or `"*"`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum InstallSchemaSet {
    Named(BTreeMap<String, String>),
    All(String),
}
