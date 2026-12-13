//! Prove cloud JSON replies decode by HTTP status, not by probing CloudApiError.
//!
//! For every JSON success reply named by ROUTES: serialize a minimal body, decode it
//! as the route type at status 200, and require that it does not also decode as the closed
//! CloudApiError. Non-2xx bodies decode as that type only, for every code of the closed list;
//! any other non-2xx body is the undeclared refusal.
//! No network. Invoked from the contracts CI job.

mod account;
mod cover;
mod registry;

use std::collections::BTreeSet;

use lastdb_cloud_api::auth::DeveloperKeyCreateResponse;
use lastdb_cloud_api::decode::{decode_json_reply, CloudReplyError};
use lastdb_cloud_api::error::{CloudApiError, CloudErrorCode};
use lastdb_cloud_api::route::{ResponseBody, ROUTES};

use account::cover_account;
use registry::cover_registry;

fn main() {
    let mut covered = BTreeSet::new();
    cover_account(&mut covered);
    cover_registry(&mut covered);
    require_routes(&covered);
    prove_error_path();
    println!(
        "cloud decode proof: {} ROUTES JSON replies round-trip by status",
        covered.len()
    );
}

fn require_routes(covered: &BTreeSet<String>) {
    let required: BTreeSet<String> = ROUTES
        .iter()
        .filter(|route| {
            !route.reply.is_empty()
                && route
                    .responses
                    .iter()
                    .any(|r| matches!(r.body, ResponseBody::Json(_)))
        })
        .map(|route| route.reply.to_owned())
        .collect();
    let missing: Vec<_> = required.difference(covered).cloned().collect();
    if !missing.is_empty() {
        panic!("cloud decode proof missing ROUTES reply fixtures: {missing:?}");
    }
}

fn prove_error_path() {
    for code in CloudErrorCode::ALL {
        let body = serde_json::to_vec(&CloudApiError::new(*code)).expect("error body");
        match decode_json_reply::<DeveloperKeyCreateResponse>(403, &body) {
            Err(CloudReplyError::Refused { status: 403, error }) if error.code == *code => {}
            other => panic!("expected refusal {code}, got {other:?}"),
        }
        match decode_json_reply::<DeveloperKeyCreateResponse>(200, &body) {
            Err(CloudReplyError::Shape) => {}
            other => panic!("error body at 200 must be Shape, got {other:?}"),
        }
    }
    // A code outside the closed list, a body without a code and a gateway body are all the
    // undeclared refusal: the status, and nothing read from the body.
    for body in [
        br#"{"code":"not_a_declared_code"}"#.as_slice(),
        br#"{"error":"text without a code"}"#.as_slice(),
        br#"{"message":"Forbidden"}"#.as_slice(),
        b"".as_slice(),
    ] {
        match decode_json_reply::<DeveloperKeyCreateResponse>(403, body) {
            Err(CloudReplyError::Undeclared { status: 403 }) => {}
            other => panic!("expected undeclared refusal, got {other:?}"),
        }
    }
}
