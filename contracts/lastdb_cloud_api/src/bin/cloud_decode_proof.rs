//! Prove cloud JSON replies decode by HTTP status, not by probing CloudApiError.
//!
//! For every JSON success reply named by [`lastdb_cloud_api::route::ROUTES`]: serialize a
//! minimal body, decode it as the route type at status 200, and refuse the old probe that
//! first parsed the body as the closed [`CloudApiError`] envelope. Non-2xx bodies decode as
//! that envelope only. No network. Invoked from the contracts CI job.

use std::collections::BTreeSet;

use lastdb_cloud_api::auth::{
    CliRegisterResponse, CloudApiError, DeveloperBillCreditResponse, DeveloperEarningsResponse,
    DeveloperKeyCreateResponse, DeveloperKeyListResponse, DeveloperKeyRevokeResponse,
    DeveloperKeyValidateResponse, OkResponse, PaymentHostedUrlResponse, PaymentStatusResponse,
};
use lastdb_cloud_api::decode::{decode_json_reply, CloudReplyError};
use lastdb_cloud_api::mailbox::{MailboxUploadResponse, MailboxVoucherResponse};
use lastdb_cloud_api::node_release::NodeList;
use lastdb_cloud_api::registry::{
    IndexSignatureEnvelope, InterfaceListDoc, OwnerAppMetadata, OwnerAppResponse,
    PublishAppResponse, RankDocumentDto, RegistryHealthResponse, RevokeAppResponse,
    RotateAppKeyResponse, SignedInterfaceListEnvelope, UploadTarballResponse,
    VersionedInterfaceListDoc, WithdrawAppResponse,
};
use lastdb_cloud_api::route::{ResponseBody, ROUTES};
use serde::de::DeserializeOwned;
use serde::Serialize;

fn main() {
    let mut covered = BTreeSet::new();
    cover(
        &mut covered,
        "CliRegisterResponse",
        &CliRegisterResponse {
            ok: true,
            api_key: Some("ldc_".to_owned() + &"a".repeat(48)),
            user_hash: Some("b".repeat(64)),
        },
    );
    cover(
        &mut covered,
        "PaymentStatusResponse",
        &PaymentStatusResponse {
            ok: true,
            user_hash: "b".repeat(64),
            configured: true,
            status: "active".into(),
            can_checkout: true,
            can_manage: true,
            review_required: false,
        },
    );
    cover(
        &mut covered,
        "PaymentHostedUrlResponse",
        &PaymentHostedUrlResponse {
            ok: true,
            url: "https://example.test/checkout".into(),
        },
    );
    cover(&mut covered, "OkResponse", &OkResponse { ok: true });
    cover(
        &mut covered,
        "DeveloperKeyCreateResponse",
        &DeveloperKeyCreateResponse {
            ok: true,
            key: "ldc_".to_owned() + &"c".repeat(48),
            prefix: "ldc_cccccccccc...".into(),
            created_at: 1,
            delegate_key: None,
            app_id: None,
        },
    );
    cover(
        &mut covered,
        "DeveloperKeyListResponse",
        &DeveloperKeyListResponse {
            ok: true,
            keys: vec![],
        },
    );
    cover(
        &mut covered,
        "DeveloperKeyRevokeResponse",
        &DeveloperKeyRevokeResponse { ok: true },
    );
    cover(
        &mut covered,
        "DeveloperKeyValidateResponse",
        &DeveloperKeyValidateResponse {
            ok: true,
            valid: true,
            user_hash: Some("b".repeat(64)),
            error: None,
            delegate_key: None,
            app_id: None,
        },
    );
    cover(
        &mut covered,
        "DeveloperEarningsResponse",
        &DeveloperEarningsResponse {
            ok: true,
            origin_referrals: 0,
            origin_invoices_credited: 0,
            total_earned_cents: 0,
            pending_cents: 0,
            cleared_cents: 0,
            credited_cents: 0,
            clawed_back_cents: 0,
            clearing_hold_days: 30,
        },
    );
    cover(
        &mut covered,
        "DeveloperBillCreditResponse",
        &DeveloperBillCreditResponse {
            ok: true,
            credit_id: "cred_1".into(),
            amount_cents: 100,
            remaining_cleared_cents: 0,
        },
    );
    cover(
        &mut covered,
        "MailboxUploadResponse",
        &MailboxUploadResponse {
            url: "https://example.test/put".into(),
            expires_in_seconds: 60,
            key: format!("m/{}", "d".repeat(64)),
        },
    );
    cover(
        &mut covered,
        "MailboxVoucherResponse",
        &MailboxVoucherResponse {
            voucher_hash: "e".repeat(64),
            address: "d".repeat(64),
            ends_at_ms: 1,
        },
    );
    cover(
        &mut covered,
        "PublishAppResponse",
        &PublishAppResponse {
            status: "published".into(),
        },
    );
    cover(
        &mut covered,
        "OwnerAppResponse",
        &OwnerAppResponse {
            metadata: OwnerAppMetadata {
                account: "acct".into(),
                status: "active".into(),
                audience: None,
                publisher_key: "pk".into(),
                source: None,
                private_prefix: None,
            },
            interfaces: vec![],
            tarballs: vec![],
            key_rotations: vec![],
            revocations: vec![],
        },
    );
    cover(
        &mut covered,
        "WithdrawAppResponse",
        &WithdrawAppResponse {
            status: "withdrawn".into(),
        },
    );
    cover(
        &mut covered,
        "RevokeAppResponse",
        &RevokeAppResponse {
            status: "revoked".into(),
        },
    );
    cover(
        &mut covered,
        "UploadTarballResponse",
        &UploadTarballResponse {
            app_id: "app".into(),
            sha: "f".repeat(40),
            tarball_sha256: "a".repeat(64),
            size: 1,
            status: "stored".into(),
        },
    );
    cover(
        &mut covered,
        "RotateAppKeyResponse",
        &RotateAppKeyResponse {
            app_id: "app".into(),
            key_id: "kid".into(),
            rotated_at: None,
        },
    );
    cover(
        &mut covered,
        "RegistryHealthResponse",
        &RegistryHealthResponse {
            environment: "dev".into(),
            revision: "a".repeat(40),
        },
    );
    cover(
        &mut covered,
        "InterfaceListDoc",
        &InterfaceListDoc {
            list_version: 1,
            channel: "stable".into(),
            api_version: 1,
            generated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            environment: None,
            seq: 1,
            apps: vec![],
            releases: vec![],
            tarballs: Default::default(),
            revocations: vec![],
            key_rotations: vec![],
        },
    );
    let sig = IndexSignatureEnvelope {
        alg: "ed25519".into(),
        key_id: "a".repeat(64),
        payload_sha256: "b".repeat(64),
        sig: "c".repeat(88),
    };
    cover(&mut covered, "IndexSignatureEnvelope", &sig);
    cover(
        &mut covered,
        "VersionedInterfaceListDoc",
        &VersionedInterfaceListDoc {
            list_version: 2,
            channel: "stable".into(),
            api_version: 1,
            generated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            environment: None,
            seq: 1,
            apps: vec![],
            releases: vec![],
            tarballs: Default::default(),
            revocations: vec![],
            key_rotations: vec![],
        },
    );
    cover(
        &mut covered,
        "SignedInterfaceListEnvelope",
        &SignedInterfaceListEnvelope {
            payload: "e30=".into(),
            signature: sig.clone(),
        },
    );
    cover(
        &mut covered,
        "RankDocumentDto",
        &RankDocumentDto {
            rank_version: 1,
            channel: "stable".into(),
            api_version: 1,
            generated_at: "2026-01-01T00:00:00Z".into(),
            seq: 1,
            apps: vec![],
            schemas: vec![],
        },
    );
    cover(
        &mut covered,
        "NodeList",
        &NodeList {
            list_version: 1,
            kind: "node".into(),
            channel: "nightly".into(),
            target: "aarch64-apple-darwin".into(),
            generated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            environment: None,
            seq: 1,
            releases: vec![],
        },
    );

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
    let missing: Vec<_> = required.difference(&covered).cloned().collect();
    if !missing.is_empty() {
        panic!("cloud decode proof missing ROUTES reply fixtures: {missing:?}");
    }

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

    println!(
        "cloud decode proof: {} ROUTES JSON replies round-trip by status",
        covered.len()
    );
}

fn cover<T: Serialize + DeserializeOwned>(covered: &mut BTreeSet<String>, name: &str, value: &T) {
    let bytes = serde_json::to_vec(value).unwrap_or_else(|e| panic!("{name}: serialize: {e}"));
    decode_json_reply::<T>(200, &bytes).unwrap_or_else(|e| panic!("{name}: 200 decode: {e:?}"));
    // The regression: probing CloudApiError first rejects any success body with extra fields.
    if serde_json::from_slice::<CloudApiError>(&bytes).is_ok() {
        let keys = success_keys(&bytes);
        let allowed = BTreeSet::from([
            "ok".to_owned(),
            "code".to_owned(),
            "error".to_owned(),
            "message".to_owned(),
            "field".to_owned(),
            "check".to_owned(),
        ]);
        if !keys.is_subset(&allowed) {
            panic!("{name}: success body parsed as CloudApiError despite extra fields {keys:?}");
        }
    }
    covered.insert(name.to_owned());
}

fn success_keys(bytes: &[u8]) -> BTreeSet<String> {
    match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(serde_json::Value::Object(map)) => map.keys().cloned().collect(),
        _ => BTreeSet::new(),
    }
}
