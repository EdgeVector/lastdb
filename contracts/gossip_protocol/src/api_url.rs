//! Ephemeral direct-transfer replies. These credentials never enter gossip or recovery locators.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{storage, ContractError, Hex32, Scope, U64};

/// Largest canonical exact-part credential; one legal credential always fits a URL page.
pub const MAX_UPLOAD_URL_CANONICAL_BYTES: usize = 128 * 1024;
/// Aggregate canonical URL-array budget, separate from the bounded claim and reply framing.
pub const MAX_UPLOAD_URL_PAGE_BYTES: usize = 512 * 1024;

/// Short-lived credential for one exact direct provider operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemporaryUrl {
    /// HTTPS provider URL; adapter must additionally match its configured target.
    pub url: String,
    /// Exact signed request headers with lowercase names and bounded, control-free values.
    pub headers: BTreeMap<String, String>,
    /// Exclusive credential expiry, never beyond applicable authorization.
    pub expires_at_ms: U64,
}

impl TemporaryUrl {
    /// Structural validation only; configured-host/provider signature checks remain in adapters.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.url.len() > 8192
            || !self.url.starts_with("https://")
            || self
                .url
                .chars()
                .any(|value| value.is_control() || value.is_whitespace())
            || self.url.contains('#')
            || self.headers.len() > 32
            || self.expires_at_ms.get() == 0
        {
            return Err(ContractError::Invalid("control.url"));
        }
        let authority = self
            .url
            .strip_prefix("https://")
            .unwrap_or_default()
            .split(['/', '?'])
            .next()
            .unwrap_or_default();
        if authority.is_empty() || authority.contains('@') {
            return Err(ContractError::Invalid("control.url.authority"));
        }
        for (name, value) in &self.headers {
            if name.is_empty()
                || name.len() > 128
                || value.len() > 8192
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                || value.chars().any(char::is_control)
            {
                return Err(ContractError::Invalid("control.url.headers"));
            }
        }
        Ok(())
    }

    /// Enforce exclusive current-time and applicable-grant/slot bounds.
    pub fn check_lifetime(
        &self,
        upper_now_ms: U64,
        not_after_ms: U64,
    ) -> Result<(), ContractError> {
        self.check()?;
        if self.expires_at_ms <= upper_now_ms || self.expires_at_ms > not_after_ms {
            return Err(ContractError::Invalid("control.url.expiry"));
        }
        Ok(())
    }
}

/// Only one exact persisted R2 or B2 multipart part; never a whole-object credential.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadUrl {
    /// Bound allocation slot; URL issuance cannot create another object identity.
    pub slot: storage::SlotId,
    /// Configured provider target id.
    pub target_id: Hex32,
    /// Exact permanent key from the durable claim.
    pub object_key: String,
    /// Exact bytes authorized by this one part PUT.
    pub bytes: U64,
    /// Exact part checksum, qualified against provider behavior.
    pub sha256: Hex32,
    /// One-based part number from the persisted exact plan.
    pub part_number: U64,
    /// Existing ExeMem-owned multipart id; no initiation/completion credential is returned.
    pub upload_id: String,
    /// Ephemeral PUT credential, never a gossip payload.
    pub lease: TemporaryUrl,
}

impl UploadUrl {
    /// Check exact scope and bounded part framing without performing provider calls.
    pub fn check(&self) -> Result<(), ContractError> {
        self.slot.check()?;
        storage::check_key(&self.object_key)?;
        self.lease.check()?;
        if self.target_id == Hex32::ZERO
            || self.sha256 == Hex32::ZERO
            || self.bytes.get() == 0
            || self.part_number.get() == 0
            || self.part_number.get() > storage::MAX_UPLOAD_PARTS as u64
        {
            return Err(ContractError::Invalid("control.upload_url"));
        }
        storage::check_opaque(&self.upload_id, "control.upload_id")?;
        if self.canonical_size()? > MAX_UPLOAD_URL_CANONICAL_BYTES {
            return Err(ContractError::Invalid("control.upload_url.bytes"));
        }
        Ok(())
    }

    /// Actual canonical encoded length for building a bounded prefix, including JSON escaping.
    pub fn canonical_size(&self) -> Result<usize, ContractError> {
        let value = serde_json::to_value(self).map_err(|_| ContractError::Encoding)?;
        app_identity_crypto::canonicalize(&value)
            .map(|bytes| bytes.len())
            .map_err(|_| ContractError::Encoding)
    }

    /// Match the durable exact plan and cap expiry by both slot and current grant.
    pub fn check_against_claim(
        &self,
        claim: &storage::SlotClaim,
        upper_now_ms: U64,
        applicable_until_ms: U64,
    ) -> Result<(), ContractError> {
        self.check()?;
        claim.check()?;
        self.lease.check_lifetime(
            upper_now_ms,
            std::cmp::min(
                applicable_until_ms,
                claim.intent.authorizations_not_after_ms,
            ),
        )?;
        if self.slot != claim.intent.id
            || self.target_id != claim.intent.target_id
            || self.object_key != claim.intent.key
        {
            return Err(ContractError::Invalid("control.upload_url.claim"));
        }
        let plan = &claim.multipart;
        let part = plan
            .parts
            .iter()
            .find(|part| part.number == self.part_number)
            .ok_or(ContractError::Invalid("control.upload_url.part"))?;
        if self.upload_id != plan.upload_id
            || self.bytes != part.bytes
            || self.sha256 != part.sha256
        {
            return Err(ContractError::Invalid("control.upload_url.part_binding"));
        }
        Ok(())
    }
}

/// A GET for one exact permanently identified authorized object/version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DownloadUrl {
    /// Permanent R2 or B2 identity; the lease never replaces this recovery reference.
    pub object: storage::PhysicalObject,
    /// Exact proof of this object's published or checkpoint reference.
    pub evidence: super::ReadEvidence,
    /// Ephemeral GET credential, never forwarded through gossip.
    pub lease: TemporaryUrl,
}

impl DownloadUrl {
    /// Validate object framing and mutation-log publication binding.
    pub fn check(&self) -> Result<(), ContractError> {
        self.object.check()?;
        self.lease.check()?;
        self.evidence.check()
    }

    /// Match request scope and cap the GET by the current recipient's permission.
    pub fn check_authorized(
        &self,
        scope: &Scope,
        upper_now_ms: U64,
        applicable_until_ms: U64,
    ) -> Result<(), ContractError> {
        self.check()?;
        if self.object.scope() != scope {
            return Err(ContractError::Invalid("control.download_url.scope"));
        }
        self.lease.check_lifetime(upper_now_ms, applicable_until_ms)
    }
}
