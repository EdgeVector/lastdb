//! Independent bulletin HTTP vocabulary and pure operation authorization. No routes are installed.

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};

use crate::auth::{verify_lease, Lease};
use crate::item::Item;
use crate::{
    canonical, hash_bytes, verifying_key, Actor, ContractError, Id, Scope, Signed, Slot,
    StatementBody, MAX_ITEMS, MAX_REQUEST_BYTES, MAX_REQUEST_LIFETIME_MS, MAX_TTL_MS, U64,
};

/// Every bulletin data operation uses POST; no mutable URL or provider key is accepted.
pub const METHOD: &str = "POST";
/// Maximum opaque service continuation token, including any authenticated scope bindings.
pub const MAX_CURSOR_BYTES: usize = 2048;

/// The complete fixed v1 operation vocabulary, independent of relay and gossip protocols.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    /// Conditionally replace one authorized finite slot with its next signed card.
    Put {
        /// Current revision, or the original predecessor for an exact already-completed retry.
        expected_revision: U64,
        /// Original writer-signed encrypted item; the service never decrypts it.
        item: Box<Signed<Item>>,
    },
    /// Read one exact allocated slot, applying expiry before returning any payload.
    Get {
        /// Permanent slot identity and generation in this request's board.
        slot: Slot,
        /// True requests readable card bytes; false requests only durable slot metadata.
        include_item: bool,
    },
    /// Read a bounded page; an empty page may still have a continuation token.
    List {
        /// Opaque token authenticated by the adapter for the same scope and subject.
        cursor: Option<String>,
        /// Maximum returned items, independently limited by encoded page bytes.
        limit: U64,
    },
    /// Conditionally replace one authorized slot with a stable deletion tombstone.
    Delete {
        /// Exact allocated slot generation; deleting does not create a reusable new slot.
        slot: Slot,
        /// Original revision before this operation, retained for idempotent retries.
        expected_revision: U64,
    },
}

impl Operation {
    /// Exact HTTP path covered implicitly by the signed operation discriminant.
    #[must_use]
    pub const fn path(&self) -> &'static str {
        match self {
            Self::Put { .. } => "/bulletin/v1/put",
            Self::Get { .. } => "/bulletin/v1/get",
            Self::List { .. } => "/bulletin/v1/list",
            Self::Delete { .. } => "/bulletin/v1/delete",
        }
    }
}

/// Subject-signed operation, including the exact issuer lease and replay deadline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Exact service/account/board generations expected by the receiving adapter.
    pub scope: Scope,
    /// App and node identity that signs this request.
    pub subject: Actor,
    /// Digest of the complete issuer-signed lease supplied outside this signed body.
    pub lease_digest: Id,
    /// Deterministic digest of this body with this field replaced by zero.
    pub request_id: Id,
    /// Exclusive request deadline; unchanged bytes are retried only within this window.
    pub not_after_ms: U64,
    /// Exact typed operation, with no arbitrary route, object key or extension map.
    pub operation: Operation,
}

impl StatementBody for Request {
    const DOMAIN: &'static str = "exemem-bulletin-request-v1";
    const MAX_BYTES: usize = MAX_REQUEST_BYTES;

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.subject.check()?;
        self.lease_digest.check()?;
        self.request_id.check()?;
        if self.not_after_ms.get() == 0 || self.request_id != self.derived_request_id()? {
            return Err(ContractError::Invalid("request.identity_or_deadline"));
        }
        match &self.operation {
            Operation::Put {
                expected_revision,
                item,
            } => {
                item.canonical_bytes()?;
                let header = &item.body.header;
                if header.scope != self.scope
                    || header.writer != self.subject
                    || expected_revision.get().checked_add(1) != Some(header.revision.get())
                {
                    return Err(ContractError::Invalid("request.put.item"));
                }
            }
            Operation::Get { slot, .. } => slot.check()?,
            Operation::List { cursor, limit } => {
                check_cursor(cursor)?;
                if limit.get() == 0 || limit.get() > MAX_ITEMS as u64 {
                    return Err(ContractError::Invalid("request.list.limit"));
                }
            }
            Operation::Delete {
                slot,
                expected_revision,
            } => {
                slot.check()?;
                if expected_revision.get().checked_add(1).is_none() {
                    return Err(ContractError::Invalid("request.delete.revision"));
                }
            }
        }
        Ok(())
    }
}

impl Request {
    /// Bind the entire request, including its deadline, to an identifier that cannot be refreshed.
    pub fn derived_request_id(&self) -> Result<Id, ContractError> {
        let mut body = self.clone();
        body.request_id = Id::ZERO;
        let mut bytes = b"exemem-bulletin-request-id-v1\0".to_vec();
        bytes.extend_from_slice(&canonical(&body)?);
        Ok(hash_bytes(&bytes))
    }

    /// Fill the deterministic identifier after all other fields are final, before signing.
    pub fn bind_request_id(mut self) -> Result<Self, ContractError> {
        self.request_id = self.derived_request_id()?;
        self.check()?;
        Ok(self)
    }

    /// Require exclusive expiry and at most one short request lifetime from trusted current time.
    pub fn check_lifetime(&self, now_ms: U64) -> Result<(), ContractError> {
        let latest = now_ms
            .get()
            .checked_add(MAX_REQUEST_LIFETIME_MS)
            .ok_or(ContractError::Invalid("request.clock_overflow"))?;
        if now_ms >= self.not_after_ms || self.not_after_ms.get() > latest {
            return Err(ContractError::Invalid("request.inactive"));
        }
        Ok(())
    }
}

/// Complete authorization input; the lease is hash-bound rather than a substituted bearer proof.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorizationBundle {
    /// Exact issuer-signed capability named by the request's lease digest.
    pub lease: Signed<Lease>,
    /// Exact subject-signed request; adapters additionally enforce the raw 64 KiB body cap.
    pub request: Signed<Request>,
}

/// Verify issuer and subject signatures, current capability, scope, operation rights and bounds.
///
/// This authorizes an attempted operation; the adapter must still transact against durable
/// slot/account-generation fences. No clock, billing lookup, nonce write or database I/O occurs.
pub fn verify_bundle(
    bundle: &AuthorizationBundle,
    issuer: &VerifyingKey,
    expected_scope: &Scope,
    now_ms: U64,
) -> Result<(), ContractError> {
    let request = &bundle.request.body;
    verify_lease(
        &bundle.lease,
        issuer,
        expected_scope,
        &request.subject,
        now_ms,
    )?;
    bundle
        .request
        .verify(&verifying_key(request.subject.signing_key)?)?;
    request.check_lifetime(now_ms)?;
    let lease = &bundle.lease.body;
    if request.scope != *expected_scope
        || request.lease_digest != bundle.lease.digest()?
        || request.not_after_ms > lease.not_after_ms
        || canonical(bundle)?.len() > MAX_REQUEST_BYTES
    {
        return Err(ContractError::Invalid("request.lease_or_scope"));
    }
    match &request.operation {
        Operation::Get {
            slot,
            include_item: false,
        } if lease.read || lease.allows_write(slot) => Ok(()),
        Operation::Get {
            include_item: true, ..
        }
        | Operation::List { .. }
            if lease.read =>
        {
            Ok(())
        }
        Operation::Put { item, .. } if lease.allows_write(&item.body.header.slot) => {
            item.verify(&verifying_key(request.subject.signing_key)?)?;
            let latest = now_ms
                .get()
                .checked_add(MAX_TTL_MS)
                .ok_or(ContractError::Invalid("request.put.clock_overflow"))?;
            let expiry = item.body.header.expires_at_ms;
            if expiry <= now_ms || expiry > lease.not_after_ms || expiry.get() > latest {
                return Err(ContractError::Invalid("request.put.expiry"));
            }
            Ok(())
        }
        Operation::Delete { slot, .. } if lease.allows_write(slot) => Ok(()),
        _ => Err(ContractError::Invalid("request.permission")),
    }
}

/// Stable deletion identity survives fresh request deadlines and renewed equivalent capabilities.
pub fn delete_id(
    scope: &Scope,
    subject: &Actor,
    slot: &Slot,
    expected_revision: U64,
) -> Result<Id, ContractError> {
    scope.check()?;
    subject.check()?;
    slot.check()?;
    if expected_revision.get().checked_add(1).is_none() {
        return Err(ContractError::Invalid("delete.revision"));
    }
    let mut bytes = b"exemem-bulletin-delete-id-v1\0".to_vec();
    bytes.extend_from_slice(&canonical(&(scope, subject, slot, expected_revision))?);
    Ok(hash_bytes(&bytes))
}

/// Check only cursor framing; authentication and exact continuation scope belong to the adapter.
pub(crate) fn check_cursor(cursor: &Option<String>) -> Result<(), ContractError> {
    if cursor.as_ref().is_some_and(|value| {
        value.is_empty() || value.len() > MAX_CURSOR_BYTES || value.chars().any(char::is_control)
    }) {
        return Err(ContractError::Invalid("cursor"));
    }
    Ok(())
}
