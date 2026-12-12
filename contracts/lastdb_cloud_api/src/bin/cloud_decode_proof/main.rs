//! Prove cloud JSON replies decode by HTTP status, not by probing CloudApiError.
//!
//! For every JSON success reply named by ROUTES: serialize a minimal body, decode it
//! as the route type at status 200, and refuse the old probe that parsed the body as
//! the closed CloudApiError envelope. Non-2xx bodies decode as that envelope only.
//! No network. Invoked from the contracts CI job.

mod account;
mod cover;
mod registry;

use std::collections::BTreeSet;

use lastdb_cloud_api::auth::{CloudApiError, DeveloperKeyCreateResponse};
use lastdb_cloud_api::decode::{decode_json_reply, CloudReplyError};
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
    let err_body = serde_json::to_vec(&CloudApiError {
        ok: Some(false),
        code: Some("PAID_ACCOUNT_REQUIRED".into()),
        error: Some("paid account required".into()),
        message: None,
        field: None,
        check: None,
    })
    .expect("error body");
    match decode_json_reply::<DeveloperKeyCreateResponse>(403, &err_body) {
        Err(CloudReplyError::Http {
            status: 403,
            detail: Some(detail),
        }) if detail == "paid account required" => {}
        other => panic!("expected HTTP 403 detail, got {other:?}"),
    }
    match decode_json_reply::<DeveloperKeyCreateResponse>(200, &err_body) {
        Err(CloudReplyError::Shape) => {}
        other => panic!("error body at 200 must be Shape, got {other:?}"),
    }
}
