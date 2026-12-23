//! Owner-only verification used while preparing a hosted snapshot.
//! This opt-in, node-only envelope and snapshot_cleanup use the standard
//! list and trim paths. The ordinary public request and response types
//! remain unchanged. A relay without these extensions refuses the request.
//! An explicit signed envelope keeps ordinary listings unchanged. An older
//! relay cannot mistake the response for a verified file inventory.

use crate::{BlobList, BlobListAnswer, BlobListRequest, Endpoint, Route, RouteInfo};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub verify_files: BlobListRequest,
}

#[derive(Serialize, Deserialize)]
pub struct Answer {
    pub page: BlobListAnswer,
    /// Exact confirmed absences only. The value is the previously signed
    /// leaf name, if the upload was named. Never include a provider path.
    pub missing: BTreeMap<String, Option<String>>,
}

pub struct SnapshotFiles;

impl Endpoint for SnapshotFiles {
    const ROUTE: Route = Route::BlobList;
    const INFO: RouteInfo = BlobList::INFO;
    type Request = Request;
    type Answer = Answer;
    fn database_id(request: &Request) -> &str {
        &request.verify_files.database_id
    }
}
