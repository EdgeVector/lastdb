//! The LastDB Cloud route table. One entry per HTTP operation; OpenAPI reads this list.

// lint:file-size-ok cloud ROUTES table: one compact entry per HTTP operation

use super::{
    Auth, Body, Method, NoRequest, ResponseBody, Route, RouteInfo, RouteResponse, ADDRESS,
    API_VERSION, APP_ID, CHANNEL, KEY_PREFIX, NODE_CHANNEL, PREFIX, TARGET,
};
use crate::auth::{
    CliRegisterRequest, CliRegisterResponse, DeveloperBillCreditRequest,
    DeveloperBillCreditResponse, DeveloperEarningsResponse, DeveloperKeyCreateRequest,
    DeveloperKeyCreateResponse, DeveloperKeyListResponse, DeveloperPayoutAccountResponse,
    DeveloperPayoutRequest, DeveloperPayoutResponse, EmptyRequest, PaymentCheckoutRequest,
    PaymentHostedUrlResponse, PaymentStatusResponse, CLI_REGISTER_PATH, DEVELOPER_API_KEYS_PATH,
    DEVELOPER_API_KEY_PATH_TEMPLATE, DEVELOPER_EARNINGS_CREDIT_PATH, DEVELOPER_EARNINGS_PATH,
    DEVELOPER_EARNINGS_PAYOUT_ACCOUNT_PATH, DEVELOPER_EARNINGS_PAYOUT_PATH, PAYMENTS_CHECKOUT_PATH,
    PAYMENTS_PORTAL_PATH, PAYMENTS_STATUS_PATH, USAGE_PATH,
};
use crate::mailbox::{
    MailboxInviteUploadRequest, MailboxUploadRequest, MailboxUploadResponse, MailboxVoucherRequest,
    MailboxVoucherResponse, MAILBOX_INVITE_UPLOAD_PATH, MAILBOX_UPLOAD_PATH, MAILBOX_VOUCHER_PATH,
};
use crate::node_release::{NodeList, NODE_LIST_PATH_TEMPLATE, NODE_LIST_SIG_PATH_TEMPLATE};
use crate::registry::{
    IndexSignatureEnvelope, OwnerAppResponse, PublishAppRequest, PublishAppResponse,
    RegistryHealthResponse, RotateAppKeyRequest, RotateAppKeyResponse, SignedAppRevocation,
    SignedInterfaceListEnvelope, UploadTarballRequest, UploadTarballResponse, WithdrawAppRequest,
    WithdrawAppResponse, REGISTRY_APP_KEY_ROTATIONS_PATH_TEMPLATE, REGISTRY_APP_PATH_TEMPLATE,
    REGISTRY_APP_RELEASES_PATH_TEMPLATE, REGISTRY_APP_REVOKE_PATH_TEMPLATE,
    REGISTRY_APP_TARBALLS_PATH_TEMPLATE, REGISTRY_APP_WITHDRAW_PATH_TEMPLATE, REGISTRY_HEALTH_PATH,
    REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE, REGISTRY_SIGNED_HEALTH_PATH_TEMPLATE,
    REGISTRY_SIGNED_RANK_PATH_TEMPLATE, REGISTRY_SIGNED_RECOMMEND_PATH_TEMPLATE,
    REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE,
};
use crate::registry_count::{AppCountRequest, AppCountResponse, REGISTRY_APP_COUNT_PATH_TEMPLATE};
use crate::registry_profile::{
    PublishProfileRequest, PublishProfileResponse, REGISTRY_APP_PROFILE_PATH_TEMPLATE,
};
use crate::registry_rating::{
    AppRatingResponse, AppRatingStatement, REGISTRY_APP_RATINGS_PATH_TEMPLATE,
};
use crate::registry_revocation::RevokeAppResponse;
use crate::registry_store::REGISTRY_SIGNED_STORE_PATH_TEMPLATE;
use usage_events::UsageEvent;

const ERR: ResponseBody = ResponseBody::Error;
const BIN: ResponseBody = ResponseBody::Binary;
const EMPTY: ResponseBody = ResponseBody::Empty;

cloud_routes! {
    CliRegisterRoute: Post CLI_REGISTER_PATH, "cliRegister",
        Json(CliRegisterRequest) => CliRegisterResponse, auth None, path_params [],
        responses ["200": "The device API key and the account id" => ResponseBody::Json("CliRegisterResponse"), "400": "Invalid member; field timestamp (outside the clock window, Date header), environment (another environment), public_key, device_id, nonce or idempotency_key" => ERR, "401": "The signature does not verify (field signature)" => ERR, "409": "The nonce was already used (field nonce), or a reused key with different bytes or an unresolved outcome (field idempotency_key)" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false, idempotent true,
        "Self-register a node identity and issue a device API key";
    PaymentsStatusRoute: Get PAYMENTS_STATUS_PATH, "paymentsStatus",
        None(NoRequest) => PaymentStatusResponse, auth Bearer, path_params [],
        responses ["200": "Account payment status" => ResponseBody::Json("PaymentStatusResponse"), "401": "Rejected cloud API key" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Inspect cloud subscription and billing state for the authenticated account";
    PaymentsCheckoutRoute: Post PAYMENTS_CHECKOUT_PATH, "paymentsCheckout",
        Json(PaymentCheckoutRequest) => PaymentHostedUrlResponse, auth Bearer, path_params [],
        responses ["200": "Hosted checkout URL" => ResponseBody::Json("PaymentHostedUrlResponse"), "400": "Invalid or ineligible origin_app" => ERR, "401": "Rejected cloud API key" => ERR, "409": "Checkout conflicts with account state" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Create a hosted Stripe Checkout session URL";
    PaymentsPortalRoute: Post PAYMENTS_PORTAL_PATH, "paymentsPortal",
        Json(EmptyRequest) => PaymentHostedUrlResponse, auth Bearer, path_params [],
        responses ["200": "Hosted billing portal URL" => ResponseBody::Json("PaymentHostedUrlResponse"), "400": "Invalid request" => ERR, "401": "Rejected cloud API key" => ERR, "409": "The account has no subscription to manage" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Create a hosted Stripe Billing Portal session URL";
    DeveloperKeysCreateRoute: Post DEVELOPER_API_KEYS_PATH, "developerKeysCreate",
        Json(DeveloperKeyCreateRequest) => DeveloperKeyCreateResponse, auth Bearer, path_params [],
        responses ["200": "Newly created developer API key" => ResponseBody::Json("DeveloperKeyCreateResponse"), "400": "Invalid delegate_key, app_id or idempotency_key" => ERR, "401": "Rejected cloud API key" => ERR, "403": "Paid subscription required (code paid_account_required)" => ERR, "409": "The Idempotency-Key has different request bytes or an unresolved outcome (field idempotency_key)" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false, idempotent true,
        "Issue a new developer API key for app registry publication";
    DeveloperKeysListRoute: Get DEVELOPER_API_KEYS_PATH, "developerKeysList",
        None(NoRequest) => DeveloperKeyListResponse, auth Bearer, path_params [],
        responses ["200": "Developer API key metadata rows" => ResponseBody::Json("DeveloperKeyListResponse"), "401": "Rejected cloud API key" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "List developer API key prefixes for the authenticated account";
    DeveloperKeysRevokeRoute: Delete DEVELOPER_API_KEY_PATH_TEMPLATE, "developerKeysRevoke",
        None(NoRequest) => NoRequest, auth Bearer, path_params [KEY_PREFIX],
        responses ["204": "Revoked; a key already revoked is revoked again" => EMPTY, "400": "Invalid key prefix, or the prefix of a device key" => ERR, "401": "Rejected cloud API key" => ERR, "404": "No developer key with this prefix" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Revoke a developer API key by its prefix";
    UsageEventRoute: Post USAGE_PATH, "usageEvent",
        Json(UsageEvent) => NoRequest, auth None, path_params [],
        responses ["204": "Accepted" => EMPTY, "400": "Invalid or refused usage event body" => EMPTY, "429": "Install hourly rate limit" => EMPTY],
        contract_only false, mailbox_origin false,
        "Ingest one anonymous usage event";
    DeveloperEarningsRoute: Get DEVELOPER_EARNINGS_PATH, "developerEarnings",
        None(NoRequest) => DeveloperEarningsResponse, auth Bearer, path_params [],
        responses ["200": "Aggregate developer earnings summary" => ResponseBody::Json("DeveloperEarningsResponse"), "401": "Rejected cloud API key" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Inspect aggregate Origin App earnings and clearing balances";
    DeveloperEarningsCreditRoute: Post DEVELOPER_EARNINGS_CREDIT_PATH, "developerEarningsCredit",
        Json(DeveloperBillCreditRequest) => DeveloperBillCreditResponse, auth Bearer, path_params [],
        responses ["200": "Applied billing credit receipt" => ResponseBody::Json("DeveloperBillCreditResponse"), "400": "Invalid credit amount or idempotency_key" => ERR, "401": "Rejected cloud API key" => ERR, "403": "Active paid subscription required" => ERR, "409": "Requested credit exceeds available cleared earnings, or the Idempotency-Key has different request bytes or an unresolved outcome (field idempotency_key)" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false, idempotent true,
        "Apply cleared developer earnings as a billing credit on this account's LastDB Cloud subscription";
    DeveloperEarningsPayoutAccountRoute: Post DEVELOPER_EARNINGS_PAYOUT_ACCOUNT_PATH, "developerEarningsPayoutAccount",
        Json(EmptyRequest) => DeveloperPayoutAccountResponse, auth Bearer, path_params [],
        responses ["200": "Payout account readiness and Stripe-hosted URL" => ResponseBody::Json("DeveloperPayoutAccountResponse"), "400": "Invalid request" => ERR, "401": "Rejected cloud API key" => ERR, "403": "US payout region required, or cash payouts are not available for this account" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Create or resume Stripe Connect payout onboarding, or open the Express Dashboard when ready";
    DeveloperEarningsPayoutRoute: Post DEVELOPER_EARNINGS_PAYOUT_PATH, "developerEarningsPayout",
        Json(DeveloperPayoutRequest) => DeveloperPayoutResponse, auth Bearer, path_params [],
        responses ["200": "Cash payout transfer receipt" => ResponseBody::Json("DeveloperPayoutResponse"), "400": "Invalid payout amount or idempotency_key" => ERR, "401": "Rejected cloud API key" => ERR, "403": "Ready US Stripe Connect recipient required" => ERR, "409": "Requested payout exceeds available cleared earnings, is below the minimum, or the Idempotency-Key has different request bytes or an unresolved outcome (field idempotency_key)" => ERR, "500": "Account service failed" => ERR, "503": "Account service busy or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false, idempotent true,
        "Pay out cleared developer earnings as a Stripe Connect cash transfer to the linked US bank account";
    MailboxUploadRoute: Post MAILBOX_UPLOAD_PATH, "mailboxUpload",
        Json(MailboxUploadRequest) => MailboxUploadResponse, auth Bearer, path_params [],
        responses ["200": "Presigned PUT for that one key" => ResponseBody::Json("MailboxUploadResponse"), "400": "invalid address, sha256, size, or kind" => ERR, "401": "unauthorized credentials" => ERR, "403": "paid_account_required; forbidden: live d/<address> belongs to another account (field address); or quota_exceeded: the storage quota is spent (field quota.bytes)" => ERR, "409": "already_exists: m/<address> is write-once and already exists" => ERR, "413": "size exceeds the kind cap (mailbox 64 KiB, deliver 10 MiB)" => ERR, "429": "rate_limited: the hourly upload count; a service older than quota_exceeded also sends it, not retryable, for the storage quota (field quota.bytes)" => ERR, "503": "unavailable: a store write lost a race or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Presign one mailbox or deliver upload";
    MailboxVoucherRoute: Post MAILBOX_VOUCHER_PATH, "mailboxVoucher",
        Json(MailboxVoucherRequest) => MailboxVoucherResponse, auth Bearer, path_params [],
        responses ["200": "Stored voucher hash, bound address, and end time" => ResponseBody::Json("MailboxVoucherResponse"), "400": "invalid voucher_hash, address, or ends_at_ms" => ERR, "401": "unauthorized credentials" => ERR, "403": "paid_account_required, or quota_exceeded: the storage quota is spent (field quota.bytes)" => ERR, "409": "already_exists: the voucher hash is already registered" => ERR, "429": "rate_limited: the hourly count; a service older than quota_exceeded also sends it, not retryable, for the storage quota (field quota.bytes)" => ERR, "503": "unavailable: a store write lost a race or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Register one invite upload voucher";
    MailboxInviteUploadRoute: Post MAILBOX_INVITE_UPLOAD_PATH, "mailboxInviteUpload",
        Json(MailboxInviteUploadRequest) => MailboxUploadResponse, auth None, path_params [],
        responses ["200": "Presigned PUT for that one mailbox key" => ResponseBody::Json("MailboxUploadResponse"), "400": "invalid voucher, address, sha256, or size" => ERR, "403": "unknown, expired, already used, or wrong-address voucher; or quota_exceeded: the storage quota of the registering account is spent (field quota.bytes)" => ERR, "409": "already_exists: m/<address> is write-once and already exists" => ERR, "413": "size exceeds 64 KiB" => ERR, "429": "rate_limited: the hourly upload count of the registering account; a service older than quota_exceeded also sends it, not retryable, for its storage quota (field quota.bytes)" => ERR, "503": "unavailable: a store write lost a race or a dependency is not available; retry after Retry-After" => ERR],
        contract_only false, mailbox_origin false,
        "Presign one invite request upload";
    MailboxPublicReadRoute: Get "/m/{address}", "mailboxPublicRead",
        None(NoRequest) => NoRequest, auth None, path_params [ADDRESS],
        responses ["200": "Sealed object bytes" => BIN, "404": "No object at this address" => EMPTY],
        contract_only false, mailbox_origin true,
        "Public GET of one mailbox object";
    DeliverPublicReadRoute: Get "/d/{address}", "deliverPublicRead",
        None(NoRequest) => NoRequest, auth None, path_params [ADDRESS],
        responses ["200": "Sealed object bytes" => BIN, "404": "No object at this address" => EMPTY],
        contract_only false, mailbox_origin true,
        "Public GET of one deliver object";
    RegistryPublishRoute: Post REGISTRY_APP_RELEASES_PATH_TEMPLATE, "registryPublishRelease",
        Json(PublishAppRequest) => PublishAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "App release listed" => ResponseBody::Json("PublishAppResponse"), "400": "Invalid app release request" => ERR, "401": "Rejected developer API key" => ERR, "403": "Paid subscription or publisher scope required" => ERR, "409": "Stale publisher key or conflicting listing" => ERR, "413": "Request exceeds the app manifest or publication size limit" => ERR, "500": "The registry rejected a catalog consistency check" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Publish the exact bytes of a signed app release statement";
    RegistryPublishProfileRoute: Post REGISTRY_APP_PROFILE_PATH_TEMPLATE, "registryPublishProfile",
        Json(PublishProfileRequest) => PublishProfileResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "App profile stored" => ResponseBody::Json("PublishProfileResponse"), "400": "Invalid app profile request, unknown category, or malformed tag" => ERR, "401": "Rejected developer API key" => ERR, "403": "Paid subscription or publisher scope required" => ERR, "404": "App not found or not owned by caller" => ERR, "409": "Stale publisher key" => ERR, "413": "Request exceeds the registry limit" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Publish the exact bytes of a signed app profile statement";
    RegistryCountRoute: Post REGISTRY_APP_COUNT_PATH_TEMPLATE, "registryCount",
        Json(AppCountRequest) => AppCountResponse, auth OptionalBearer, path_params [APP_ID],
        responses ["200": "Event counted" => ResponseBody::Json("AppCountResponse"), "400": "Invalid count request" => ERR, "401": "Rejected developer API key" => ERR, "404": "App not on a public list" => ERR, "413": "Request exceeds the registry limit" => ERR, "429": "Too many requests" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Count one first install of a listed public app; a developer API key makes it a verified count, once for the account";
    RegistryRateRoute: Post REGISTRY_APP_RATINGS_PATH_TEMPLATE, "registryRate",
        Json(AppRatingStatement) => AppRatingResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Rating stored" => ResponseBody::Json("AppRatingResponse"), "400": "Invalid rating" => ERR, "401": "Rejected developer API key" => ERR, "403": "The account owns the app" => ERR, "404": "App not on a public list" => ERR, "413": "Request exceeds the registry limit" => ERR, "429": "Too many requests" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Rate a listed public app from 1 to 5 stars; one rating for each account, and a later one replaces it";
    RegistryInspectRoute: Get REGISTRY_APP_PATH_TEMPLATE, "registryInspect",
        None(NoRequest) => OwnerAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Owner app metadata and interfaces" => ResponseBody::Json("OwnerAppResponse"), "400": "Invalid app ID" => ERR, "401": "Rejected developer API key" => ERR, "403": "Publisher scope required" => ERR, "404": "App not found or not owned by caller" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Inspect owned app metadata, private list prefix, and published interfaces";
    RegistryWithdrawRoute: Post REGISTRY_APP_WITHDRAW_PATH_TEMPLATE, "registryWithdraw",
        Json(WithdrawAppRequest) => WithdrawAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Withdrawal confirmation" => ResponseBody::Json("WithdrawAppResponse"), "400": "Invalid withdrawal request" => ERR, "401": "Rejected developer API key" => ERR, "403": "Publisher scope required" => ERR, "404": "App or listing not found" => ERR, "409": "Stale publisher key or conflicting listing" => ERR, "413": "Request exceeds the registry limit" => ERR, "500": "The registry rejected a catalog consistency check" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Withdraw a published app release from a channel and API version";
    RegistryRevokeRoute: Post REGISTRY_APP_REVOKE_PATH_TEMPLATE, "registryRevoke",
        Json(SignedAppRevocation) => RevokeAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Revocation confirmation" => ResponseBody::Json("RevokeAppResponse"), "400": "Invalid revocation request" => ERR, "401": "Rejected developer API key" => ERR, "403": "Root owner key required" => ERR, "404": "App not found" => ERR, "409": "Stale publisher key" => ERR, "413": "Request exceeds the registry limit" => ERR, "500": "The registry rejected a catalog consistency check" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Submit a root-signed app release or key revocation";
    RegistryUploadTarballRoute: Post REGISTRY_APP_TARBALLS_PATH_TEMPLATE, "registryUploadTarball",
        Json(UploadTarballRequest) => UploadTarballResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Tarball uploaded" => ResponseBody::Json("UploadTarballResponse"), "400": "Invalid tarball request" => ERR, "401": "Rejected developer API key" => ERR, "403": "Paid subscription required or scope mismatch" => ERR, "404": "App not found or not owned by caller" => ERR, "409": "Stale publisher key or conflicting tarball digest" => ERR, "413": "Tarball exceeds 5 MiB limit or archive limits" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Upload a publisher-signed immutable source tarball for an app commit";
    RegistryRotateKeyRoute: Post REGISTRY_APP_KEY_ROTATIONS_PATH_TEMPLATE, "registryKeyRotation",
        Json(RotateAppKeyRequest) => RotateAppKeyResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Rotated root publisher key confirmation" => ResponseBody::Json("RotateAppKeyResponse"), "400": "Invalid key or rotation signature" => ERR, "401": "Rejected developer API key" => ERR, "403": "Root owner key required" => ERR, "404": "App not found" => ERR, "409": "Stale publisher key" => ERR, "413": "Request exceeds the registry limit" => ERR, "500": "The registry rejected a catalog consistency check" => ERR, "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Rotate the root publisher key of an owned app with a statement signed by the old and the new key";
    RegistryHealthRoute: Get REGISTRY_HEALTH_PATH, "registryHealth",
        None(NoRequest) => RegistryHealthResponse, auth None, path_params [],
        responses ["200": "Registry environment and deployed revision" => ResponseBody::Json("RegistryHealthResponse"), "503": "Registry service unavailable" => ERR],
        contract_only false, mailbox_origin false,
        "Check app registry API health, active environment, and deployed commit";
    RegistrySignedReleaseListRoute: Get REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE, "registrySignedReleaseList",
        None(NoRequest) => SignedInterfaceListEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch atomic versioned catalogue and signature" => ResponseBody::Json("SignedInterfaceListEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch atomic versioned catalogue and signature";
    RegistryPrivateSignedReleaseListRoute: Get REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE, "registryPrivateSignedReleaseList",
        None(NoRequest) => SignedInterfaceListEnvelope, auth None, path_params [PREFIX, CHANNEL, API_VERSION],
        responses ["200": "Fetch atomic versioned catalogue and signature" => ResponseBody::Json("SignedInterfaceListEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch atomic versioned catalogue and signature";
    RegistrySignedRankRoute: Get REGISTRY_SIGNED_RANK_PATH_TEMPLATE, "registrySignedRank",
        None(NoRequest) => SignedInterfaceListEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch atomic signed rank document and signature" => ResponseBody::Json("SignedInterfaceListEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch atomic signed rank document and signature";
    RegistrySignedRecommendRoute: Get REGISTRY_SIGNED_RECOMMEND_PATH_TEMPLATE, "registrySignedRecommend",
        None(NoRequest) => SignedInterfaceListEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch atomic signed recommendation document and signature" => ResponseBody::Json("SignedInterfaceListEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch atomic signed recommendation document and signature";
    RegistrySignedStoreRoute: Get REGISTRY_SIGNED_STORE_PATH_TEMPLATE, "registrySignedStore",
        None(NoRequest) => SignedInterfaceListEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch atomic signed store document and signature" => ResponseBody::Json("SignedInterfaceListEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch atomic signed store document and signature";
    RegistrySignedHealthRoute: Get REGISTRY_SIGNED_HEALTH_PATH_TEMPLATE, "registrySignedHealth",
        None(NoRequest) => SignedInterfaceListEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch atomic signed health document and signature" => ResponseBody::Json("SignedInterfaceListEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch atomic signed health document and signature";
    NodeListRoute: Get NODE_LIST_PATH_TEMPLATE, "nodeList",
        None(NoRequest) => NodeList, auth None, path_params [NODE_CHANNEL, TARGET],
        responses ["200": "Fetch signed LastDB node release list" => ResponseBody::Json("NodeList"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch signed LastDB node release list";
    NodeListSigRoute: Get NODE_LIST_SIG_PATH_TEMPLATE, "nodeListSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [NODE_CHANNEL, TARGET],
        responses ["200": "Fetch Ed25519 signature envelope for node release list" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch Ed25519 signature envelope for node release list";
}
