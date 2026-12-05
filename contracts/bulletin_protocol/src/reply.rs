//! Issuer-signed results bound to exact requests and durable slot outcomes.

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};

use crate::api::{check_cursor, delete_id, Operation, Request};
use crate::item::Item;
use crate::state::{SlotRecord, SlotState};
use crate::{
    verifying_key, Actor, ContractError, Id, Scope, Signed, StatementBody, MAX_ITEMS,
    MAX_PAGE_BYTES, U64,
};

/// Stable provider-independent refusal vocabulary; adapters map these codes to HTTP status.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalCode {
    /// Unsupported protocol or revision.
    Version,
    /// Invalid encoding, structure or request bindings.
    Invalid,
    /// Invalid signature, capability or requested permission.
    Unauthorized,
    /// Exclusive request or capability deadline has passed.
    Expired,
    /// The requested allocated resource is not present; not a missing-live-payload signal.
    NotFound,
    /// Conditional revision or generation does not match durable authority.
    Conflict,
    /// A raw or canonical byte bound was exceeded.
    TooLarge,
    /// Finite account, board or slot allocation is exhausted.
    Quota,
    /// A bounded service rate limit prevented this operation.
    RateLimited,
    /// Temporary provider uncertainty, including a missing unexpired live payload.
    Retry,
}

impl RefusalCode {
    /// Stable HTTP mapping, independent of raw provider status or error text.
    #[must_use]
    pub const fn http_status(self) -> u16 {
        match self {
            Self::Version | Self::Invalid => 400,
            Self::Unauthorized => 401,
            Self::Expired | Self::Quota => 403,
            Self::NotFound => 404,
            Self::Conflict => 409,
            Self::TooLarge => 413,
            Self::RateLimited => 429,
            Self::Retry => 503,
        }
    }
}

/// Exact closed result vocabulary; boxed Rust fields have unchanged JSON encoding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReplyResult {
    /// The signed item won its conditional transition, or the identical retry was recognized.
    Put {
        /// Exact persisted next slot record, never an inferred success from payload existence.
        slot: Box<SlotRecord>,
        /// Digest of the original complete writer-signed item.
        item_id: Id,
    },
    /// One authoritative slot and its currently readable payload, if any.
    Get {
        /// Durable head remains visible even when its live payload has expired.
        slot: Box<SlotRecord>,
        /// Exact request mode; false forbids card bytes even when the slot is live.
        include_item: bool,
        /// Always absent in metadata mode; card mode requires bytes for an unexpired live record.
        item: Option<Box<Signed<Item>>>,
    },
    /// A bounded sorted page, which may be empty while a continuation remains.
    List {
        /// Current unexpired writer-signed items, unique by exact slot generation.
        items: Vec<Signed<Item>>,
        /// Authenticated continuation scoped to the same subject and board; not a count promise.
        next: Option<String>,
    },
    /// Conditional deletion succeeded or its exact already-completed retry was recognized.
    Deleted {
        /// Exact persisted next deletion tombstone; never a reusable empty generation.
        slot: Box<SlotRecord>,
        /// Stable deletion identity independent of request deadline and equivalent lease renewal.
        delete_id: Id,
    },
    /// Stable refusal; a partial provider write is not silently presented as terminal success.
    Refused {
        /// Provider-independent reason interpreted by callers.
        code: RefusalCode,
        /// Optional positive retry delay in milliseconds, not an extension of authorization.
        retry_after_ms: Option<U64>,
    },
}

/// Service-authenticated result for one exact signed request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    /// Exact service/account/board generation in the request.
    pub scope: Scope,
    /// Exact app/signing subject whose request is answered.
    pub subject: Actor,
    /// Digest of the complete original signed request, including its signature and deadline.
    pub request_digest: Id,
    /// Trusted service time used for this result's expiry filtering.
    pub issued_at_ms: U64,
    /// Exact typed outcome; no arbitrary payload or provider object URL.
    pub result: ReplyResult,
}

impl StatementBody for Reply {
    const DOMAIN: &'static str = "exemem-bulletin-reply-v1";
    const MAX_BYTES: usize = MAX_PAGE_BYTES;

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.subject.check()?;
        self.request_digest.check()?;
        if self.issued_at_ms.get() == 0 {
            return Err(ContractError::Invalid("reply.issued_at_ms"));
        }
        match &self.result {
            ReplyResult::Put { slot, item_id } => {
                self.check_slot(slot, true)?;
                item_id.check()?;
                if !matches!(slot.state, SlotState::Live { item_id: id, .. } if id == *item_id) {
                    return Err(ContractError::Invalid("reply.put.slot"));
                }
            }
            ReplyResult::Get {
                slot,
                include_item,
                item,
            } => {
                self.check_slot(slot, false)?;
                self.check_get(slot, *include_item, item.as_deref())?;
            }
            ReplyResult::List { items, next } => {
                check_cursor(next)?;
                if items.len() > MAX_ITEMS
                    || !items
                        .windows(2)
                        .all(|pair| pair[0].body.header.slot < pair[1].body.header.slot)
                {
                    return Err(ContractError::Invalid("reply.list.order_or_count"));
                }
                for item in items {
                    self.check_item(item)?;
                }
            }
            ReplyResult::Deleted { slot, delete_id } => {
                self.check_slot(slot, true)?;
                delete_id.check()?;
                if !matches!(slot.state, SlotState::Deleted { delete_id: id } if id == *delete_id) {
                    return Err(ContractError::Invalid("reply.delete.slot"));
                }
            }
            ReplyResult::Refused {
                code,
                retry_after_ms,
            } => {
                if retry_after_ms.is_some_and(|delay| delay.get() == 0)
                    || (retry_after_ms.is_some()
                        && !matches!(code, RefusalCode::RateLimited | RefusalCode::Retry))
                {
                    return Err(ContractError::Invalid("reply.retry_after_ms"));
                }
            }
        }
        Ok(())
    }
}

impl Reply {
    fn check_slot(&self, slot: &SlotRecord, own: bool) -> Result<(), ContractError> {
        slot.check()?;
        if slot.scope != self.scope || (own && slot.writer != self.subject) {
            return Err(ContractError::Invalid("reply.slot.target"));
        }
        Ok(())
    }

    fn check_item(&self, item: &Signed<Item>) -> Result<(), ContractError> {
        item.verify(&verifying_key(item.body.header.writer.signing_key)?)?;
        if item.body.header.scope != self.scope
            || item.body.header.expires_at_ms <= self.issued_at_ms
        {
            return Err(ContractError::Invalid("reply.item.target_or_expiry"));
        }
        Ok(())
    }

    fn check_get(
        &self,
        slot: &SlotRecord,
        include_item: bool,
        item: Option<&Signed<Item>>,
    ) -> Result<(), ContractError> {
        if !include_item {
            return if item.is_none() {
                Ok(())
            } else {
                Err(ContractError::Invalid("reply.get.metadata_payload"))
            };
        }
        if let Some(item) = item {
            self.check_item(item)?;
            return slot.check_live_item(item);
        }
        if matches!(slot.state, SlotState::Live { expires_at_ms, .. }
            if expires_at_ms > self.issued_at_ms)
        {
            return Err(ContractError::Invalid("reply.get.missing_live_payload"));
        }
        Ok(())
    }
}

/// Verify the configured issuer and exact operation/outcome binding for a known signed request.
///
/// This establishes historical binding only. Current lease and rendering/disclosure gates
/// remain caller responsibilities; a signature renews neither a lease nor an item's expiry.
pub fn verify_reply(
    request: &Signed<Request>,
    reply: &Signed<Reply>,
    issuer: &VerifyingKey,
) -> Result<(), ContractError> {
    request.verify(&verifying_key(request.body.subject.signing_key)?)?;
    reply.verify(issuer)?;
    let expected = &request.body;
    let actual = &reply.body;
    if expected.scope != actual.scope
        || expected.subject != actual.subject
        || request.digest()? != actual.request_digest
    {
        return Err(ContractError::Invalid("reply.request"));
    }
    match (&expected.operation, &actual.result) {
        (_, ReplyResult::Refused { .. }) => Ok(()),
        (
            Operation::Put {
                expected_revision,
                item,
            },
            ReplyResult::Put { slot, item_id },
        ) => {
            slot.check_live_item(item)?;
            if expected_revision.get().checked_add(1) != Some(slot.revision.get())
                || item.digest()? != *item_id
            {
                return Err(ContractError::Invalid("reply.put.request"));
            }
            Ok(())
        }
        (
            Operation::Get {
                slot: expected_slot,
                include_item: expected_mode,
            },
            ReplyResult::Get {
                slot, include_item, ..
            },
        ) if *expected_slot == slot.slot && expected_mode == include_item => Ok(()),
        (Operation::List { limit, .. }, ReplyResult::List { items, .. })
            if items.len() as u64 <= limit.get() =>
        {
            Ok(())
        }
        (
            Operation::Delete {
                slot: expected_slot,
                expected_revision,
            },
            ReplyResult::Deleted {
                slot,
                delete_id: actual_id,
            },
        ) => {
            let expected_id = delete_id(
                &expected.scope,
                &expected.subject,
                expected_slot,
                *expected_revision,
            )?;
            if *expected_slot != slot.slot
                || expected_id != *actual_id
                || expected_revision.get().checked_add(1) != Some(slot.revision.get())
            {
                return Err(ContractError::Invalid("reply.delete.request"));
            }
            Ok(())
        }
        _ => Err(ContractError::Invalid("reply.operation")),
    }
}
