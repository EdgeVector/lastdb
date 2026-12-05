//! Typed read evidence. A permanent object identity alone is never authorization.

use serde::{Deserialize, Serialize};

use crate::{recovery, storage, ContractError, Hex32, Lane, NodeKey, Scope, Signed, StatementBody};

/// Exact proof the adapter must load, verify and link to the requested object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadEvidence {
    /// A verified published log or its exact B2 dependency.
    Published {
        /// Digest of the complete signed Publication statement.
        publication_digest: Hex32,
    },
    /// A selected verified snapshot or its digest-verified inventory members.
    Snapshot {
        /// Digest of the complete owner-signed snapshot manifest.
        manifest_digest: Hex32,
    },
    /// Published encrypted proposal envelopes, readable under normal database read grants.
    Pending {
        /// Digest of the complete signed pending Publication statement.
        publication_digest: Hex32,
    },
}

impl ReadEvidence {
    /// Reject placeholder commitments; proof signature and object membership are separate.
    pub fn check(&self) -> Result<(), ContractError> {
        let digest = match self {
            Self::Published { publication_digest } | Self::Pending { publication_digest } => {
                publication_digest
            }
            Self::Snapshot { manifest_digest } => manifest_digest,
        };
        if *digest == Hex32::ZERO {
            return Err(ContractError::Invalid("control.read.evidence"));
        }
        Ok(())
    }

    /// Validate exact log/B2 membership after the adapter verifies issuer and active scope.
    /// Both lanes require the independent current-reader gate; only the owner decrypts proposals.
    pub fn check_publication_reference(
        &self,
        scope: &Scope,
        object: &storage::PhysicalObject,
        publication: &Signed<storage::Publication>,
    ) -> Result<(), ContractError> {
        self.check()?;
        object.check()?;
        let (expected_digest, lane) = match self {
            Self::Published { publication_digest } => (*publication_digest, Lane::Published),
            Self::Pending { publication_digest } => (*publication_digest, Lane::Pending),
            Self::Snapshot { .. } => {
                return Err(ContractError::Invalid("control.read.evidence_kind"))
            }
        };
        if publication.digest()? != expected_digest
            || publication.body.scope != *scope
            || object.scope() != scope
            || publication.body.file.stream.lane != lane
        {
            return Err(ContractError::Invalid("control.read.publication_binding"));
        }
        let referenced = match object {
            storage::PhysicalObject::R2(value) => publication.body.object == *value,
            storage::PhysicalObject::B2(value) => publication
                .body
                .b2
                .iter()
                .any(|reference| reference.object == *value),
        };
        if !referenced {
            return Err(ContractError::Invalid("control.read.unreferenced_object"));
        }
        Ok(())
    }

    /// Check direct snapshot roots, after owner signature and selected-generation verification.
    ///
    /// Native-pack and B2 leaves require digest-verified inventory membership;
    /// this helper deliberately does not accept an arbitrary claimed leaf list.
    /// `expected_owner` comes from the caller's verified birth, not this manifest.
    pub fn check_snapshot_root_reference(
        &self,
        scope: &Scope,
        subject: NodeKey,
        expected_owner: NodeKey,
        object: &storage::R2ObjectRef,
        manifest: &Signed<recovery::SnapshotManifest>,
    ) -> Result<(), ContractError> {
        self.check()?;
        object.check()?;
        manifest.body.check()?;
        let Self::Snapshot { manifest_digest } = self else {
            return Err(ContractError::Invalid("control.read.evidence_kind"));
        };
        let body = &manifest.body;
        if manifest.digest()? != *manifest_digest
            || body.attempt.scope != *scope
            || object.scope != *scope
            || body.publisher != expected_owner
        {
            return Err(ContractError::Invalid("control.read.snapshot_binding"));
        }
        if body.owner_state.as_ref() == Some(object) {
            return if subject == expected_owner {
                Ok(())
            } else {
                Err(ContractError::Invalid("control.read.owner_state"))
            };
        }
        if ![&body.store_inventory, &body.b2_inventory, &body.anchors].contains(&object) {
            return Err(ContractError::Invalid("control.read.snapshot_reference"));
        }
        Ok(())
    }

    /// Bind one native-pack/B2 leaf through its bounded digest-verified snapshot inventory.
    /// Owner signature, selected-generation and current reader checks remain required.
    pub fn check_snapshot_inventory_reference(
        &self,
        scope: &Scope,
        object: &storage::PhysicalObject,
        manifest: &Signed<recovery::SnapshotManifest>,
        proof: &crate::inventory::InventoryProof,
    ) -> Result<(), ContractError> {
        self.check()?;
        object.check()?;
        let Self::Snapshot { manifest_digest } = self else {
            return Err(ContractError::Invalid("control.read.evidence_kind"));
        };
        if manifest.digest()? != *manifest_digest
            || manifest.body.attempt.scope != *scope
            || object.scope() != scope
        {
            return Err(ContractError::Invalid("control.read.snapshot_binding"));
        }
        let kind = match object {
            storage::PhysicalObject::R2(_) => crate::inventory::InventoryKind::StorePacks,
            storage::PhysicalObject::B2(_) => crate::inventory::InventoryKind::B2Blobs,
        };
        if proof.verify(&manifest.body, kind)? != *object {
            return Err(ContractError::Invalid("control.read.snapshot_leaf"));
        }
        Ok(())
    }
}
