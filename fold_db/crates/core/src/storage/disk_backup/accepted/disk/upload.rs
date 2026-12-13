//! Upload position of the spool. It is part of the spool's state row, so the position and the
//! acknowledgement it confirms are one write.

use super::Error;
use disk_format::dto_store::{CloudScopeRow, SpoolUploadCheckpointRow as Checkpoint};
use lastdb_cloud_api::scalar::{AccountId, CloudScope, DecimalU64};

/// Identity of the destination this home publishes to.
#[derive(Clone)]
pub struct UploadIdentity {
    /// Account and generation admitted by the cloud.
    pub scope: CloudScope,
    /// Cloud environment selected by the saved connection.
    pub environment: String,
    /// Database identifier in that scope.
    pub database_id: String,
    /// Device assigning sequence numbers to these edits.
    pub device_id: String,
    /// Signing identity of those cloud entries.
    pub writer_key: String,
}

/// The confirmed local coordinates of an upload.
#[derive(Clone, Copy)]
pub struct UploadPosition {
    /// Highest writer sequence known to have been saved for this device.
    pub writer_seq: u64,
    /// Accepted spool position confirmed or covered locally.
    pub spool_through: u64,
}

pub(super) fn checkpoint_new(identity: &UploadIdentity, position: UploadPosition) -> Checkpoint {
    Checkpoint {
        scope: CloudScopeRow {
            account_id: identity.scope.account_id.as_str().to_owned(),
            account_generation: identity.scope.account_generation.get().to_string(),
        },
        environment: identity.environment.clone(),
        database_id: identity.database_id.clone(),
        device_id: identity.device_id.clone(),
        writer_key: identity.writer_key.clone(),
        writer_seq: position.writer_seq,
        spool_through: position.spool_through,
    }
}

pub(super) fn validate_checkpoint(checkpoint: &Checkpoint) -> Result<(), Error> {
    AccountId::try_from(checkpoint.scope.account_id.clone()).map_err(|_| Error::Gap)?;
    DecimalU64::try_from(checkpoint.scope.account_generation.clone()).map_err(|_| Error::Gap)?;
    Ok(())
}

/// The position, when this checkpoint belongs to `identity`.
pub(super) fn checkpoint_position(
    checkpoint: &Checkpoint,
    identity: &UploadIdentity,
) -> Result<UploadPosition, Error> {
    if checkpoint.writer_seq == u64::MAX {
        return Err(Error::Gap);
    }
    if checkpoint.scope.account_id != identity.scope.account_id.as_str()
        || checkpoint.scope.account_generation
            != identity.scope.account_generation.get().to_string()
        || checkpoint.environment != identity.environment
        || checkpoint.database_id != identity.database_id
        || checkpoint.device_id != identity.device_id
        || checkpoint.writer_key != identity.writer_key
    {
        return Err(Error::Conflict);
    }
    Ok(UploadPosition {
        writer_seq: checkpoint.writer_seq,
        spool_through: checkpoint.spool_through,
    })
}
