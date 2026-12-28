//! Lease answers and settled-bundle comparison for direct R2 writes.

use serde::{Deserialize, Serialize};

use super::write::{WriteBegin, WriteCondition};
use relay_protocol::Upload;

/// Authority checked the stored object's exact digest and length before issuing this receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteReceipt {
    pub bytes: u64,
    pub blob_id: String,
    pub etag: String,
}

/// Authorize a PUT, replay a confirmed receipt, or stop a divergent stream writer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WriteBeginAnswer {
    Upload {
        upload: Upload,
    },
    Committed {
        receipt: WriteReceipt,
    },
    /// A different ciphertext has already been confirmed at this exact bundle key.
    BundleConflict,
}

/// The result of checking a lease against the authoritative object store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WriteCommitAnswer {
    /// Authoritative absence, or the prior matching ETag is still visible. Retry exact bytes.
    Pending,
    Committed {
        receipt: WriteReceipt,
    },
    /// Another object occupies the key. Do not advance the file cursor.
    Conflict,
}

impl WriteBegin {
    /// Compare an authenticated request with a settled lease in the same account.
    /// Only immutable bundle receipts are reusable across upload IDs.
    #[must_use]
    pub fn settled_bundle(&self, prior: &Self, receipt: &WriteReceipt) -> Option<WriteBeginAnswer> {
        if !self.target.is_bundle_file()
            || self.target != prior.target
            || self.owner_locator != prior.owner_locator
            || self.prefix != prior.prefix
            || self.condition != WriteCondition::CreateOnly
            || prior.condition != WriteCondition::CreateOnly
            || receipt.blob_id != prior.blob_id
            || receipt.bytes != prior.bytes
            || receipt.etag.is_empty()
        {
            return None;
        }
        if receipt.blob_id == self.blob_id && receipt.bytes == self.bytes {
            Some(WriteBeginAnswer::Committed {
                receipt: receipt.clone(),
            })
        } else {
            Some(WriteBeginAnswer::BundleConflict)
        }
    }
}
