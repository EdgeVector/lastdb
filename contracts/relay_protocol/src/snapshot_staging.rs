//! Snapshot staging wire types for Step 1 (server contract in lastdb-infra).
//!
//! Alternate envelope on [`crate::BlobDrop`]: ordinary [`crate::BlobDropRequest`] is
//! unchanged. An older relay without staging refuses the envelope before dropping.
//! Purpose header on `/relay/v5/log/put` is unsigned today (same trust model as
//! placement / discovery); a follow-up should cover it in the signed request.

use serde::{Deserialize, Serialize};

use crate::{BlobDrop, Endpoint, Route, RouteInfo, StreamPosition, MAX_DROP_DIGESTS};

/// Header name for a temporary snapshot upload on `/relay/v5/log/put`.
pub const PURPOSE_HEADER: &str = "x-lastdb-upload-purpose";

/// Header value that stages the upload without charging `storage_used_bytes`.
pub const PURPOSE_SNAPSHOT: &str = "snapshot";

/// `(name, value)` for a staged snapshot upload begin (and optional commit).
pub const UPLOAD_PURPOSE_SNAPSHOT: (&str, &str) = (PURPOSE_HEADER, PURPOSE_SNAPSHOT);

/// Digests one mark-retire call may name (matches [`MAX_DROP_DIGESTS`]).
pub const MARK_BATCH: usize = MAX_DROP_DIGESTS;

/// Owner marks files the upcoming snapshot will replace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MarkRetire {
    /// Current published snapshot stream position (fence), same shape as `blob/drop`.
    pub snapshot: StreamPosition,
    /// All retained stream heads (fence), same as `blob/drop`.
    pub heads: Vec<StreamPosition>,
    /// Digests to mark; 1..=25. Bytes are taken from stored rows, never from the client.
    pub blob_id: Vec<String>,
}

/// Answer after marking a batch of retirement candidates.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MarkRetireAnswer {
    /// Digests newly marked in this call.
    pub marked: u64,
    /// Relay-computed bytes newly added to the session retire total.
    pub marked_bytes: u64,
    /// Already marked, absent, or refused by drop-equivalent checks (not counted).
    pub skipped: u64,
    /// Session retire total after this call (relay sum).
    pub retire_bytes: u64,
    /// Session staged (promotable) total after this call.
    pub staged_bytes: u64,
}

/// Discriminator so an ordinary [`crate::BlobDropRequest`] is not mistaken for this envelope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// The database of the authenticated owner.
    pub database_id: String,
    /// No ordinary drop fields are accepted alongside this action.
    pub snapshot_staging: Step,
}

/// Distinct steps within snapshot staging on `blob/drop`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    /// Mark digests as retire candidates for the open staging session.
    MarkRetire {
        snapshot: StreamPosition,
        heads: Vec<StreamPosition>,
        blob_id: Vec<String>,
    },
}

impl Request {
    /// Build a mark-retire envelope for `database_id`.
    #[must_use]
    pub fn mark_retire(database_id: String, mark: MarkRetire) -> Self {
        Self {
            database_id,
            snapshot_staging: Step::MarkRetire {
                snapshot: mark.snapshot,
                heads: mark.heads,
                blob_id: mark.blob_id,
            },
        }
    }

    /// The mark payload when this request is a mark-retire step.
    #[must_use]
    pub fn as_mark_retire(&self) -> Option<MarkRetire> {
        match &self.snapshot_staging {
            Step::MarkRetire {
                snapshot,
                heads,
                blob_id,
            } => Some(MarkRetire {
                snapshot: snapshot.clone(),
                heads: heads.clone(),
                blob_id: blob_id.clone(),
            }),
        }
    }
}

/// Typed alternate envelope. It uses the existing path, signature and errors.
pub struct Staging;

impl Endpoint for Staging {
    const ROUTE: Route = Route::BlobDrop;
    const INFO: RouteInfo = BlobDrop::INFO;
    type Request = Request;
    type Answer = MarkRetireAnswer;
    fn database_id(request: &Request) -> &str {
        &request.database_id
    }
}
