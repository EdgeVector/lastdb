//! Owner-only, signed continuation of snapshot cleanup on the hosted trim route.
//! The outer body is distinct from the ordinary trim request. An older server
//! rejects it before trimming, so a lost preparation cannot lose the inventory.

use app_identity_crypto::hex_lower;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{BlobDropRequest, Endpoint, LogTrim, LogTrimAnswer, Route, RouteInfo, StreamPosition};

/// Bind an owner's retirement selection to a database and a snapshot.
pub const CLEANUP_LABEL: &str = "cloud.snapshot-cleanup";

/// Leave one transaction slot for the publication fence.
pub const PREPARE_BATCH: usize = 99;

/// Identifies the signed snapshot and the complete set of retained stream heads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct View {
    /// Signed snapshot entry id, in addition to its sequence.
    pub entry_id: String,
    /// The owner's current snapshot stream position.
    pub snapshot: StreamPosition,
    /// The remaining stream positions verified by the node.
    pub heads: Vec<StreamPosition>,
}

impl View {
    /// Bind saved instructions to exactly this view.
    ///
    /// # Errors
    /// Returns an error if the view cannot be encoded.
    pub fn id(&self) -> Result<String, serde_json::Error> {
        Ok(hex_lower(&Sha256::digest(serde_json::to_vec(self)?)))
    }

    /// Apply the ordinary drop checks and limits to a batch.
    #[must_use]
    pub fn batch(&self, database_id: &str, blob_id: Vec<String>) -> BlobDropRequest {
        BlobDropRequest {
            database_id: database_id.to_owned(),
            snapshot: self.snapshot.clone(),
            heads: self.heads.clone(),
            blob_id,
        }
    }
}

/// Durable evidence from a prior owner, never sufficient alone for deletion.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Candidate {
    /// Digest of the replaced encrypted bytes.
    pub blob_id: String,
    /// The view that authorized the selection.
    pub view: String,
    /// Owner proof for another owner device to revalidate after interruption.
    pub proof: String,
}

/// Distinct steps within signed snapshot cleanup.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    /// Page over outstanding owner instructions, in digest order.
    Recover { after: Option<String> },
    /// Persist this selection before the owner permits the trim.
    Prepare { view: View, files: Vec<Candidate> },
    /// Trim to this exact signed snapshot and finish its prepared removals.
    Advance { view: View },
}

/// Hosted cleanup request. The signature covers the entire action and scope.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// The database of the authenticated owner.
    pub database_id: String,
    /// No ordinary trim fields are accepted alongside this action.
    pub cleanup: Step,
}

/// A response identifies the completed action.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    /// A stream moved before the owner instruction could be recorded.
    Changed,
    /// Cursor is the last scanned digest, including unmarked rows.
    Outstanding {
        files: Vec<Candidate>,
        next: Option<String>,
    },
    /// All named files were marked atomically in this view.
    Prepared,
    /// A bounded trim and any confirmed logical releases during this call.
    Advanced {
        trim: LogTrimAnswer,
        removed: Vec<String>,
    },
}

/// Typed alternate envelope. It uses the existing path, signature and errors.
pub struct Cleanup;

impl Endpoint for Cleanup {
    const ROUTE: Route = Route::LogTrim;
    const INFO: RouteInfo = LogTrim::INFO;
    type Request = Request;
    type Answer = Answer;
    fn database_id(request: &Request) -> &str {
        &request.database_id
    }
}
