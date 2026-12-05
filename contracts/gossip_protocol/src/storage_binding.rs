//! Canonical file binding, independent of attempt-scoped physical object names.

use super::{SlotId, SlotRecord, SlotState};
use crate::{ContractError, FileIdentity, U64};
use serde::{Deserialize, Serialize};

/// One authority prevents competing slots from selecting incompatible publication statements.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileBinding {
    /// Exact original file, unchanged through abandoned attempts.
    pub file: FileIdentity,
    /// Monotone binding attempt.
    pub attempt: U64,
    /// The only slot permitted to publish this canonical manifest.
    pub slot: SlotId,
}

impl FileBinding {
    /// Validate the source database against its reservation scope.
    pub fn check(&self) -> Result<(), ContractError> {
        self.file.check()?;
        self.slot.check()?;
        if self.attempt.get() == 0
            || self.file.stream.database_id != self.slot.allocation.scope.database_id
        {
            return Err(ContractError::Invalid("binding.identity"));
        }
        Ok(())
    }

    /// Predicate after verifying signed terminal provider reconciliation, never HEAD-404 alone.
    pub fn allows_rebind(
        &self,
        next: &Self,
        abandoned: &SlotRecord,
        now_lower_ms: U64,
    ) -> Result<bool, ContractError> {
        self.check()?;
        next.check()?;
        abandoned.check()?;
        let SlotState::Abandoned {
            cleanup: Some(cleanup),
            ..
        } = &abandoned.state
        else {
            return Ok(false);
        };
        Ok(self.file == next.file
            && abandoned.id == self.slot
            && cleanup.body.slot == self.slot
            && now_lower_ms >= cleanup.body.reconciled_at_lower_ms
            && self.attempt.get().checked_add(1) == Some(next.attempt.get())
            && next.slot != self.slot
            && next.slot.allocation.scope == self.slot.allocation.scope)
    }
}
