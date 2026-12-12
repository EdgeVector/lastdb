//! Account and developer JSON success replies named by ROUTES.

use std::collections::BTreeSet;

use lastdb_cloud_api::auth::{
    CliRegisterResponse, DeveloperBillCreditResponse, DeveloperEarningsResponse,
    DeveloperKeyCreateResponse, DeveloperKeyListResponse, DeveloperKeyRevokeResponse,
    DeveloperKeyValidateResponse, OkResponse, PaymentHostedUrlResponse, PaymentStatusResponse,
};
use lastdb_cloud_api::mailbox::{MailboxUploadResponse, MailboxVoucherResponse};

use crate::cover::cover;

pub fn cover_account(covered: &mut BTreeSet<String>) {
    cover_payments(covered);
    cover_keys(covered);
    cover_earnings(covered);
}

fn cover_payments(covered: &mut BTreeSet<String>) {
    cover(
        covered,
        "CliRegisterResponse",
        &CliRegisterResponse {
            ok: true,
            api_key: Some("ldc_".to_owned() + &"a".repeat(48)),
            user_hash: Some("b".repeat(64)),
        },
    );
    cover(
        covered,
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
        covered,
        "PaymentHostedUrlResponse",
        &PaymentHostedUrlResponse {
            ok: true,
            url: "https://example.test/checkout".into(),
        },
    );
    cover(covered, "OkResponse", &OkResponse { ok: true });
}

fn cover_keys(covered: &mut BTreeSet<String>) {
    cover(
        covered,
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
        covered,
        "DeveloperKeyListResponse",
        &DeveloperKeyListResponse {
            ok: true,
            keys: vec![],
        },
    );
    cover(
        covered,
        "DeveloperKeyRevokeResponse",
        &DeveloperKeyRevokeResponse { ok: true },
    );
    cover(
        covered,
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
}

fn cover_earnings(covered: &mut BTreeSet<String>) {
    cover(
        covered,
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
        covered,
        "DeveloperBillCreditResponse",
        &DeveloperBillCreditResponse {
            ok: true,
            credit_id: "cred_1".into(),
            amount_cents: 100,
            remaining_cleared_cents: 0,
        },
    );
    cover(
        covered,
        "MailboxUploadResponse",
        &MailboxUploadResponse {
            url: "https://example.test/put".into(),
            expires_in_seconds: 60,
            key: format!("m/{}", "d".repeat(64)),
        },
    );
    cover(
        covered,
        "MailboxVoucherResponse",
        &MailboxVoucherResponse {
            voucher_hash: "e".repeat(64),
            address: "d".repeat(64),
            ends_at_ms: 1,
        },
    );
}
