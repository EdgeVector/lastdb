//! Owner-authorized generation changes. Activation is irreversible without a new baseline.

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    ContractError, DeviceId, EntryHash, Hex32, Lane, NodeKey, Scope, Signed, StatementBody,
    MAX_SEEN_HASHES, PROTOCOL, U64,
};

/// Exact original chain position at the old relay, before any lane-specific device changes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyPosition {
    /// Original signing key.
    pub node_key: NodeKey,
    /// Original device, including a legacy device whose entries mixed lanes.
    pub device_id: DeviceId,
    /// Exact last sequence covered by the signed baseline.
    pub seq: U64,
    /// Original canonical entry hash at that position.
    pub hash: EntryHash,
}

/// ExeMem's receipt that the source generation is fenced and its uploads are reconciled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyFence {
    /// Target generation; this receipt cannot activate another account or database.
    pub scope: Scope,
    /// Immutable identity of the old backend being fenced.
    pub source_backend: Hex32,
    /// Owner-signed baseline checkpoint proof digest.
    pub baseline: Hex32,
    /// Exact original history frontier, sorted by author/device.
    pub frontier: Vec<LegacyPosition>,
    /// Exclusive latest end of every old write authorization.
    pub authorizations_end_ms: U64,
    /// Conservative server-time upper bound when the drained fence was recorded.
    pub recorded_at_upper_ms: U64,
    /// Conservative lower bound that establishes old write authorizations have expired.
    pub recorded_at_lower_ms: U64,
}

impl StatementBody for LegacyFence {
    const DOMAIN: &'static str = "lastdb-r2-legacy-fence-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.source_backend == Hex32::ZERO
            || self.baseline == Hex32::ZERO
            || self.frontier.len() > MAX_SEEN_HASHES
            || self.recorded_at_lower_ms < self.authorizations_end_ms
            || self.recorded_at_upper_ms < self.recorded_at_lower_ms
        {
            return Err(ContractError::Invalid("migration.fence"));
        }
        for position in &self.frontier {
            if position.node_key == Hex32::ZERO
                || position.device_id == Hex32::ZERO
                || (position.seq.get() == 0) != (position.hash == Hex32::ZERO)
            {
                return Err(ContractError::Invalid("migration.frontier"));
            }
        }
        if self.frontier.windows(2).any(|pair| {
            (pair[0].node_key, pair[0].device_id) >= (pair[1].node_key, pair[1].device_id)
        }) {
            return Err(ContractError::Invalid("migration.frontier_order"));
        }
        Ok(())
    }
}

/// Publisher-selected baseline and protocol floor for one target replication generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationProfile {
    /// New generation, allocated once and never reused after cancellation or retirement.
    pub scope: Scope,
    /// Publisher established by the original database birth.
    pub owner_node_key: NodeKey,
    /// Original birth proof anchor; import cannot invent an alternate database.
    pub birth_hash: EntryHash,
    /// Verified baseline checkpoint, including protected independent pending history.
    pub baseline: Hex32,
    /// Exact signed source fence; newly created empty databases use their empty-source receipt.
    pub fence: Hex32,
    /// Minimum reader generation capability, enforced before opening or authoring.
    pub reader_protocol: u16,
    /// New home format whose opening rules refuse old relay-only binaries.
    pub required_home_format: u32,
}

impl StatementBody for ReplicationProfile {
    const DOMAIN: &'static str = "lastdb-r2-replication-profile-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.owner_node_key == Hex32::ZERO
            || [self.birth_hash, self.baseline, self.fence].contains(&Hex32::ZERO)
            || self.reader_protocol != PROTOCOL
            || self.required_home_format <= 16
        {
            return Err(ContractError::Invalid("migration.profile"));
        }
        Ok(())
    }
}

/// State in the database's single migration CAS authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum MigrationState {
    /// No new-protocol allocations or upload authorizations may exist yet.
    Prepared {
        /// Exact owner-signed profile reserved by this authority.
        profile: Hex32,
    },
    /// The one publication mode. Old-source fencing remains permanent.
    Active {
        /// Exact activated owner-signed profile.
        profile: Hex32,
    },
    /// Pre-activation cancellation, before any target allocations are permitted.
    Cancelled {
        /// Cancelled profile; this generation cannot be prepared again.
        profile: Hex32,
    },
}

impl MigrationState {
    /// Activate only after checking both signatures and the original frozen baseline bindings.
    /// The caller must also verify the baseline's bytes, privacy and local unpublished-work bar.
    pub fn activate(
        &self,
        profile: &Signed<ReplicationProfile>,
        fence: &Signed<LegacyFence>,
        owner: &VerifyingKey,
        issuer: &VerifyingKey,
    ) -> Result<Self, ContractError> {
        profile.verify(owner)?;
        fence.verify(issuer)?;
        let digest = profile.digest()?;
        if self != &(Self::Prepared { profile: digest })
            || profile.body.owner_node_key.as_bytes() != &owner.to_bytes()
            || profile.body.scope != fence.body.scope
            || profile.body.baseline != fence.body.baseline
            || profile.body.fence != fence.digest()?
        {
            return Err(ContractError::Invalid("migration.activation"));
        }
        Ok(Self::Active { profile: digest })
    }

    /// Cancel before activation. An active generation needs a new reviewed reverse baseline.
    pub fn cancel(&self, expected_profile: Hex32) -> Result<Self, ContractError> {
        if self
            != &(Self::Prepared {
                profile: expected_profile,
            })
        {
            return Err(ContractError::Invalid("migration.cancellation"));
        }
        Ok(Self::Cancelled {
            profile: expected_profile,
        })
    }
}

/// Derive a genuinely new chain per target epoch, physical device and stored-log lane.
/// Old entries keep their original identity and remain frozen under the baseline.
#[must_use]
pub fn author_device(
    scope: Scope,
    node: NodeKey,
    physical_device: DeviceId,
    lane: Lane,
) -> DeviceId {
    derived_device(
        b"lastdb-r2-author-device-v1\0",
        scope,
        node,
        physical_device,
        lane,
    )
}

/// Derive an independent owner-maintenance chain per physical device, never a shared counter.
#[must_use]
pub fn maintenance_device(scope: Scope, owner: NodeKey, physical_device: DeviceId) -> DeviceId {
    derived_device(
        b"lastdb-r2-maintenance-device-v1\0",
        scope,
        owner,
        physical_device,
        Lane::Published,
    )
}

fn derived_device(
    domain: &[u8],
    scope: Scope,
    node: NodeKey,
    physical_device: DeviceId,
    lane: Lane,
) -> DeviceId {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(scope.account_id.as_bytes());
    hash.update(scope.account_epoch.as_bytes());
    hash.update(scope.database_id.as_bytes());
    hash.update(scope.epoch.as_bytes());
    hash.update(node.as_bytes());
    hash.update(physical_device.as_bytes());
    hash.update([match lane {
        Lane::Published => 0,
        Lane::Pending => 1,
    }]);
    Hex32::from_bytes(hash.finalize().into())
}
