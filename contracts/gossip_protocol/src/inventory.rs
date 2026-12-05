//! Bounded current-snapshot hash-tree inventories and exact object membership. No I/O.

use crate::recovery::{SnapshotAttempt, SnapshotManifest};
use crate::storage::{PhysicalObject, R2ObjectKind, R2ObjectRef};
use crate::{ContractError, Hex32, Scope, StatementBody, MAX_CONTROL_BYTES, MAX_PAGE_ITEMS, U64};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum root-to-leaf pages, including both endpoints.
pub const MAX_INVENTORY_DEPTH: usize = 8;

/// Distinct roots preserve provider and snapshot-role boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryKind {
    /// Native R2 packs, excluding file blobs and private owner-state material.
    StorePacks,
    /// Exact B2 file-blob versions protected by holds.
    B2Blobs,
}

/// One counted immutable child page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryChild {
    /// Exact CheckpointAnchor bytes, scoped to the current snapshot namespace.
    pub object: R2ObjectRef,
    /// Number of leaf objects beneath that child.
    pub count: U64,
}

/// An empty inventory is one empty leaf, never an empty branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "node", rename_all = "snake_case", deny_unknown_fields)]
pub enum InventoryContents {
    /// Finite current-generation child pages.
    Branch {
        /// At most MAX_PAGE_ITEMS counted page references.
        children: Vec<InventoryChild>,
    },
    /// Exact physical objects, homogeneous by inventory kind.
    Leaf {
        /// At most MAX_PAGE_ITEMS immutable references.
        objects: Vec<PhysicalObject>,
    },
}

/// Canonical unsigned JSON page committed by its parent's SHA-256 and byte length.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryPage {
    /// Account/database/transport boundary.
    pub scope: Scope,
    /// Owner-reserved snapshot generation.
    pub snapshot_generation: U64,
    /// Native-pack versus B2 membership boundary.
    pub kind: InventoryKind,
    /// Exact branch sum or leaf length.
    pub count: U64,
    /// Bounded branch or leaf material.
    pub contents: InventoryContents,
}

impl InventoryPage {
    /// Exact RFC 8785 bytes, without newline/signing wrapper, at most one MiB.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ContractError> {
        self.check_shape()?;
        canonical_bytes(self)
    }

    /// Verify every scoped reference; B2 versions may be shared through protected holds.
    pub fn check(&self, attempt: &SnapshotAttempt) -> Result<(), ContractError> {
        self.check_shape()?;
        attempt.check()?;
        if self.scope != attempt.scope || self.snapshot_generation != attempt.generation {
            return Err(ContractError::Invalid("inventory.scope"));
        }
        match &self.contents {
            InventoryContents::Branch { children } => {
                for child in children {
                    check_namespace(&child.object, attempt)?;
                }
            }
            InventoryContents::Leaf { objects } => {
                for object in objects {
                    if let PhysicalObject::R2(object) = object {
                        check_namespace(object, attempt)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn check_shape(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.snapshot_generation.get() == 0 {
            return Err(ContractError::Invalid("inventory.generation"));
        }
        match &self.contents {
            InventoryContents::Branch { children } => self.check_branch(children),
            InventoryContents::Leaf { objects } => self.check_leaf(objects),
        }
    }

    fn check_branch(&self, children: &[InventoryChild]) -> Result<(), ContractError> {
        if children.is_empty() || children.len() > MAX_PAGE_ITEMS {
            return Err(ContractError::Invalid("inventory.children"));
        }
        let mut count = 0u64;
        for child in children {
            child.object.check()?;
            if child.object.scope != self.scope
                || child.object.kind != R2ObjectKind::CheckpointAnchor
                || child.count.get() == 0
            {
                return Err(ContractError::Invalid("inventory.child"));
            }
            count = count
                .checked_add(child.count.get())
                .ok_or(ContractError::Invalid("inventory.count_overflow"))?;
        }
        if count != self.count.get()
            || children.iter().enumerate().any(|(index, child)| {
                children.iter().take(index).any(|old| {
                    old.object.target_id == child.object.target_id
                        && old.object.key == child.object.key
                })
            })
        {
            return Err(ContractError::Invalid("inventory.count"));
        }
        Ok(())
    }

    fn check_leaf(&self, objects: &[PhysicalObject]) -> Result<(), ContractError> {
        if objects.len() > MAX_PAGE_ITEMS || objects.len() as u64 != self.count.get() {
            return Err(ContractError::Invalid("inventory.leaf_count"));
        }
        for object in objects {
            object.check()?;
            if object.scope() != &self.scope
                || !matches!(
                    (self.kind, object),
                    (
                        InventoryKind::StorePacks,
                        PhysicalObject::R2(R2ObjectRef {
                            kind: R2ObjectKind::SnapshotPack,
                            ..
                        })
                    ) | (InventoryKind::B2Blobs, PhysicalObject::B2(_))
                )
            {
                return Err(ContractError::Invalid("inventory.leaf_kind"));
            }
        }
        if objects
            .iter()
            .enumerate()
            .any(|(index, object)| objects.iter().take(index).any(|old| old == object))
        {
            return Err(ContractError::Invalid("inventory.duplicate_object"));
        }
        Ok(())
    }
}

/// One membership path, not evidence that an entire inventory is complete.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryProof {
    /// At most MAX_INVENTORY_DEPTH exact pages, root first.
    pub pages: Vec<InventoryPage>,
    /// One selected branch child per non-final page.
    pub child_indices: Vec<U64>,
    /// Exact object index in the final leaf.
    pub item_index: U64,
}

impl InventoryProof {
    /// Return exact membership under the chosen manifest root. Owner signature, selector
    /// binding and recipient permission remain external. Builders must keep whole proofs
    /// within the control cap; max-size individual pages need not fit at max depth.
    pub fn verify(
        &self,
        manifest: &SnapshotManifest,
        kind: InventoryKind,
    ) -> Result<PhysicalObject, ContractError> {
        manifest.check()?;
        if self.pages.is_empty()
            || self.pages.len() > MAX_INVENTORY_DEPTH
            || self.child_indices.len() != self.pages.len() - 1
        {
            return Err(ContractError::Invalid("inventory.proof_depth"));
        }
        for page in &self.pages {
            page.check(&manifest.attempt)?;
        }
        canonical_bytes(self)?;
        let (mut expected, mut count) = match kind {
            InventoryKind::StorePacks => (&manifest.store_inventory, manifest.store_pack_count),
            InventoryKind::B2Blobs => (&manifest.b2_inventory, manifest.b2_count),
        };
        for (level, page) in self.pages.iter().enumerate() {
            if page.kind != kind || page.count != count {
                return Err(ContractError::Invalid("inventory.proof_kind_count"));
            }
            match_page(page, expected, &manifest.attempt)?;
            match &page.contents {
                InventoryContents::Branch { children } => {
                    let index = self
                        .child_indices
                        .get(level)
                        .ok_or(ContractError::Invalid("inventory.truncated_proof"))?;
                    let index = usize::try_from(index.get())
                        .map_err(|_| ContractError::Invalid("inventory.child_index"))?;
                    let child = children
                        .get(index)
                        .ok_or(ContractError::Invalid("inventory.child_index"))?;
                    expected = &child.object;
                    count = child.count;
                }
                InventoryContents::Leaf { objects } => {
                    if level + 1 != self.pages.len() {
                        return Err(ContractError::Invalid("inventory.extra_pages"));
                    }
                    let index = usize::try_from(self.item_index.get())
                        .map_err(|_| ContractError::Invalid("inventory.item_index"))?;
                    return objects
                        .get(index)
                        .cloned()
                        .ok_or(ContractError::Invalid("inventory.item_index"));
                }
            }
        }
        Err(ContractError::Invalid("inventory.truncated_proof"))
    }
}

fn match_page(
    page: &InventoryPage,
    object: &R2ObjectRef,
    attempt: &SnapshotAttempt,
) -> Result<(), ContractError> {
    check_namespace(object, attempt)?;
    if object.kind != R2ObjectKind::CheckpointAnchor {
        return Err(ContractError::Invalid("inventory.page_kind"));
    }
    let bytes = page.canonical_bytes()?;
    if object.bytes.get() != bytes.len() as u64
        || object.sha256 != Hex32::from_bytes(Sha256::digest(&bytes).into())
    {
        return Err(ContractError::Invalid("inventory.page_digest"));
    }
    Ok(())
}

fn check_namespace(object: &R2ObjectRef, attempt: &SnapshotAttempt) -> Result<(), ContractError> {
    object.check()?;
    if object.scope != attempt.scope || !object.key.starts_with(&attempt.namespace) {
        return Err(ContractError::Invalid("inventory.namespace"));
    }
    Ok(())
}

fn canonical_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, ContractError> {
    let value = serde_json::to_value(value).map_err(|_| ContractError::Encoding)?;
    let bytes = app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
    if bytes.len() > MAX_CONTROL_BYTES {
        return Err(ContractError::Invalid("inventory.bytes"));
    }
    Ok(bytes)
}
