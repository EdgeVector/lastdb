//! Permanent slot fences. Payload TTL must never erase these authorities.

use serde::{Deserialize, Serialize};

use crate::{Actor, ContractError, Id, Item, Scope, Signed, Slot, StatementBody, U64};

/// One preprovisioned slot's current state; only its payload row has a TTL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SlotState {
    /// Provisioned authority before its first write or delete.
    Empty,
    /// Exact encrypted item admitted by the atomic slot/payload transaction.
    Live {
        /// Digest of the complete signed Item envelope.
        item_id: Id,
        /// Exact exclusive expiry copied from the signed Item header.
        expires_at_ms: U64,
    },
    /// Explicit delete fence; asynchronous payload absence does not create it.
    Deleted {
        /// Exact authenticated delete operation identity used to recognize retries.
        delete_id: Id,
    },
}

/// Single-key authority for one immutable scope, slot generation and writer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotRecord {
    /// Board and paid-account incarnations provisioned by the trusted service.
    pub scope: Scope,
    /// Slot identity and immutable generation; v1 has no reuse or fence reclamation.
    pub slot: Slot,
    /// Only this app actor may advance the authority.
    pub writer: Actor,
    /// Zero only for Empty; every subsequent transition advances by exactly one.
    pub revision: U64,
    /// Durable admission or delete result, independent of payload TTL deletion.
    pub state: SlotState,
}

impl SlotRecord {
    /// Validate the permanent authority's structure, without reading a clock or item.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.slot.check()?;
        self.writer.check()?;
        match &self.state {
            SlotState::Empty if self.revision.get() == 0 => Ok(()),
            SlotState::Live {
                item_id,
                expires_at_ms,
            } if self.revision.get() != 0 && expires_at_ms.get() != 0 => item_id.check(),
            SlotState::Deleted { delete_id } if self.revision.get() != 0 => delete_id.check(),
            _ => Err(ContractError::Invalid("slot.state")),
        }
    }

    /// Permit an exact retry or one revision advance under the same authority.
    ///
    /// Service transactions must also bind the concrete authenticated Put/Delete
    /// and its exact payload operation. This relation alone grants no permission.
    pub fn allows(&self, next: &Self) -> Result<(), ContractError> {
        self.check()?;
        next.check()?;
        if self.scope != next.scope || self.slot != next.slot || self.writer != next.writer {
            return Err(ContractError::Invalid("slot.authority"));
        }
        if self == next {
            return Ok(());
        }
        if matches!(next.state, SlotState::Empty)
            || self.revision.get().checked_add(1) != Some(next.revision.get())
        {
            return Err(ContractError::Invalid("slot.revision"));
        }
        Ok(())
    }

    /// Match one returned item to the exact live authority, without signature trust.
    ///
    /// Signature authentication and the caller's time/lease gate remain mandatory.
    pub fn check_live_item(&self, item: &Signed<Item>) -> Result<(), ContractError> {
        self.check()?;
        item.body.check()?;
        let header = &item.body.header;
        let SlotState::Live {
            item_id,
            expires_at_ms,
        } = &self.state
        else {
            return Err(ContractError::Invalid("slot.not_live"));
        };
        if header.scope != self.scope
            || header.slot != self.slot
            || header.writer != self.writer
            || header.revision != self.revision
            || header.expires_at_ms != *expires_at_ms
            || item.digest()? != *item_id
        {
            return Err(ContractError::Invalid("slot.item_binding"));
        }
        Ok(())
    }

    /// Build the exact Put result, or recognize that exact completed retry.
    ///
    /// The service must atomically condition the permanent slot update on the old
    /// revision and write the encrypted payload row with its TTL. Only trusted
    /// account provisioning may create the initial finite set of slot authorities.
    /// This pure planner does not waive current authorization: a fresh expired
    /// Put is rejected by `verify_bundle` and reconciles through metadata Get.
    pub fn plan_put(
        &self,
        expected_revision: U64,
        item: &Signed<Item>,
    ) -> Result<Self, ContractError> {
        self.check()?;
        item.body.check()?;
        let header = &item.body.header;
        let revision = next_revision(expected_revision)?;
        if header.scope != self.scope
            || header.slot != self.slot
            || header.writer != self.writer
            || header.revision != revision
        {
            return Err(ContractError::Invalid("slot.put_binding"));
        }
        let next = Self {
            scope: self.scope,
            slot: self.slot,
            writer: self.writer,
            revision,
            state: SlotState::Live {
                item_id: item.digest()?,
                expires_at_ms: header.expires_at_ms,
            },
        };
        self.check_plan(expected_revision, &next)?;
        Ok(next)
    }

    /// Build the exact Delete result, including a first deletion of an empty slot.
    ///
    /// Delete the payload and update this permanent fence in the same conditional
    /// transaction. An exact retry returns the same authority without advancing it.
    pub fn plan_delete(
        &self,
        expected_revision: U64,
        delete_id: Id,
    ) -> Result<Self, ContractError> {
        self.check()?;
        delete_id.check()?;
        let next = Self {
            scope: self.scope,
            slot: self.slot,
            writer: self.writer,
            revision: next_revision(expected_revision)?,
            state: SlotState::Deleted { delete_id },
        };
        self.check_plan(expected_revision, &next)?;
        Ok(next)
    }

    fn check_plan(&self, expected_revision: U64, next: &Self) -> Result<(), ContractError> {
        if self != next && self.revision != expected_revision {
            return Err(ContractError::Invalid("slot.expected_revision"));
        }
        self.allows(next)
    }
}

fn next_revision(expected: U64) -> Result<U64, ContractError> {
    expected
        .get()
        .checked_add(1)
        .map(U64::from)
        .ok_or(ContractError::Invalid("slot.revision_overflow"))
}
