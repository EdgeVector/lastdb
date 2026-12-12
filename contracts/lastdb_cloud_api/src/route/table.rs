//! The LastDB Cloud route table. One entry per HTTP operation; OpenAPI reads this list.

// lint:file-size-ok cloud ROUTES table: one compact entry per HTTP operation

use super::{
    Auth, Body, Method, NoRequest, ResponseBody, Route, RouteInfo, RouteResponse, ADDRESS,
    API_VERSION, APP_ID, CHANNEL, NODE_CHANNEL, PREFIX, TARGET,
};
use crate::auth::{
    CliRegisterRequest, CliRegisterResponse, DeveloperBillCreditRequest,
    DeveloperBillCreditResponse, DeveloperEarningsResponse, DeveloperKeyCreateRequest,
    DeveloperKeyCreateResponse, DeveloperKeyListResponse, DeveloperKeyRevokeRequest,
    DeveloperKeyRevokeResponse, DeveloperKeyValidateRequest, DeveloperKeyValidateResponse,
    EmptyRequest, OkResponse, PaymentCheckoutRequest, PaymentHostedUrlResponse,
    PaymentStatusResponse, PaymentWebhookRequest, CLI_REGISTER_PATH, DEVELOPER_API_KEYS_PATH,
    DEVELOPER_EARNINGS_CREDIT_PATH, DEVELOPER_EARNINGS_PATH, DEVELOPER_VALIDATE_KEY_PATH,
    PAYMENTS_CHECKOUT_PATH, PAYMENTS_PORTAL_PATH, PAYMENTS_STATUS_PATH, PAYMENTS_WEBHOOK_PATH,
    USAGE_PATH,
};
use crate::mailbox::{
    MailboxInviteUploadRequest, MailboxUploadRequest, MailboxUploadResponse, MailboxVoucherRequest,
    MailboxVoucherResponse, MAILBOX_INVITE_UPLOAD_PATH, MAILBOX_UPLOAD_PATH, MAILBOX_VOUCHER_PATH,
};
use crate::node_release::{NodeList, NODE_LIST_PATH_TEMPLATE};
use crate::registry::{
    IndexSignatureEnvelope, InterfaceListDoc, OwnerAppResponse, PublishAppRequest,
    PublishAppResponse, RankDocumentDto, RegistryHealthResponse, RotateAppKeyRequest,
    RotateAppKeyResponse, SignedAppRevocation, SignedInterfaceListEnvelope, UploadTarballRequest,
    UploadTarballResponse, VersionedInterfaceListDoc, WithdrawAppRequest, WithdrawAppResponse,
    REGISTRY_APPS_PATH, REGISTRY_APP_PATH_TEMPLATE, REGISTRY_APP_REVOKE_PATH_TEMPLATE,
    REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE, REGISTRY_APP_TARBALLS_PATH_TEMPLATE,
    REGISTRY_APP_WITHDRAW_PATH_TEMPLATE, REGISTRY_HEALTH_PATH, REGISTRY_LIST_PATH_TEMPLATE,
    REGISTRY_PRIVATE_LIST_PATH_TEMPLATE, REGISTRY_PRIVATE_RELEASE_LIST_PATH_TEMPLATE,
    REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE, REGISTRY_RANK_PATH_TEMPLATE,
    REGISTRY_RELEASE_LIST_PATH_TEMPLATE, REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE,
};
use crate::registry_revocation::RevokeAppResponse;
use usage_events::UsageEvent;

const ERR: ResponseBody = ResponseBody::Error;
const BIN: ResponseBody = ResponseBody::Binary;
const EMPTY: ResponseBody = ResponseBody::Empty;

cloud_routes! {
    CliRegisterRoute: Post CLI_REGISTER_PATH, "cliRegister",
        Json(CliRegisterRequest) => CliRegisterResponse, auth None, path_params [],
        responses ["200": "Registered account API key and user_hash" => ResponseBody::Json("CliRegisterResponse"), "400": "Invalid Ed25519 signature, timestamp, or device_id" => ERR],
        contract_only false, mailbox_origin false,
        "Self-register a node identity and issue an account API key";
    PaymentsStatusRoute: Get PAYMENTS_STATUS_PATH, "paymentsStatus",
        None(NoRequest) => PaymentStatusResponse, auth Bearer, path_params [],
        responses ["200": "Account payment status" => ResponseBody::Json("PaymentStatusResponse"), "401": "Rejected cloud API key" => ERR],
        contract_only false, mailbox_origin false,
        "Inspect cloud subscription and billing state for the authenticated account";
    PaymentsCheckoutRoute: Post PAYMENTS_CHECKOUT_PATH, "paymentsCheckout",
        Json(PaymentCheckoutRequest) => PaymentHostedUrlResponse, auth Bearer, path_params [],
        responses ["200": "Hosted checkout URL" => ResponseBody::Json("PaymentHostedUrlResponse"), "401": "Rejected cloud API key" => ERR, "422": "Invalid or ineligible origin_app" => ERR],
        contract_only false, mailbox_origin false,
        "Create a hosted Stripe Checkout session URL";
    PaymentsPortalRoute: Post PAYMENTS_PORTAL_PATH, "paymentsPortal",
        Json(EmptyRequest) => PaymentHostedUrlResponse, auth Bearer, path_params [],
        responses ["200": "Hosted billing portal URL" => ResponseBody::Json("PaymentHostedUrlResponse"), "401": "Rejected cloud API key" => ERR],
        contract_only false, mailbox_origin false,
        "Create a hosted Stripe Billing Portal session URL";
    PaymentsWebhookRoute: Post PAYMENTS_WEBHOOK_PATH, "paymentsWebhook",
        Json(PaymentWebhookRequest) => OkResponse, auth None, path_params [],
        responses ["200": "Webhook accepted" => ResponseBody::Json("OkResponse"), "400": "Invalid or unsigned Stripe notification" => ERR, "401": "Rejected Stripe-Signature" => ERR],
        contract_only false, mailbox_origin false,
        "Accept a Stripe thin-notification webhook; verify Stripe-Signature over the raw body";
    DeveloperKeysCreateRoute: Post DEVELOPER_API_KEYS_PATH, "developerKeysCreate",
        Json(DeveloperKeyCreateRequest) => DeveloperKeyCreateResponse, auth Bearer, path_params [],
        responses ["200": "Newly created developer API key" => ResponseBody::Json("DeveloperKeyCreateResponse"), "401": "Rejected cloud API key" => ERR, "403": "Paid subscription required (code: PAID_ACCOUNT_REQUIRED)" => ERR],
        contract_only false, mailbox_origin false,
        "Issue a new developer API key for app registry publication";
    DeveloperKeysListRoute: Get DEVELOPER_API_KEYS_PATH, "developerKeysList",
        None(NoRequest) => DeveloperKeyListResponse, auth Bearer, path_params [],
        responses ["200": "Developer API key metadata rows" => ResponseBody::Json("DeveloperKeyListResponse"), "401": "Rejected cloud API key" => ERR],
        contract_only false, mailbox_origin false,
        "List developer API key prefixes for the authenticated account";
    DeveloperKeysRevokeRoute: Delete DEVELOPER_API_KEYS_PATH, "developerKeysRevoke",
        Json(DeveloperKeyRevokeRequest) => DeveloperKeyRevokeResponse, auth Bearer, path_params [],
        responses ["200": "Revoked confirmation" => ResponseBody::Json("DeveloperKeyRevokeResponse"), "401": "Rejected cloud API key" => ERR],
        contract_only false, mailbox_origin false,
        "Revoke a developer API key by prefix";
    DeveloperKeysValidateRoute: Post DEVELOPER_VALIDATE_KEY_PATH, "developerKeysValidate",
        Json(DeveloperKeyValidateRequest) => DeveloperKeyValidateResponse, auth None, path_params [],
        responses ["200": "Validation result for a developer API key" => ResponseBody::Json("DeveloperKeyValidateResponse"), "400": "Invalid request body" => ERR, "500": "Lookup failed" => ERR],
        contract_only false, mailbox_origin false,
        "Validate a developer API key for app-registry publication and return its user_hash and optional bindings";
    UsageEventRoute: Post USAGE_PATH, "usageEvent",
        Json(UsageEvent) => NoRequest, auth None, path_params [],
        responses ["204": "Accepted" => EMPTY, "400": "Invalid or refused usage event body" => EMPTY, "429": "Install hourly rate limit" => EMPTY],
        contract_only false, mailbox_origin false,
        "Ingest one anonymous usage event";
    DeveloperEarningsRoute: Get DEVELOPER_EARNINGS_PATH, "developerEarnings",
        None(NoRequest) => DeveloperEarningsResponse, auth Bearer, path_params [],
        responses ["200": "Aggregate developer earnings summary" => ResponseBody::Json("DeveloperEarningsResponse"), "401": "Rejected cloud API key" => ERR],
        contract_only false, mailbox_origin false,
        "Inspect aggregate Origin App earnings and clearing balances";
    DeveloperEarningsCreditRoute: Post DEVELOPER_EARNINGS_CREDIT_PATH, "developerEarningsCredit",
        Json(DeveloperBillCreditRequest) => DeveloperBillCreditResponse, auth Bearer, path_params [],
        responses ["200": "Applied billing credit receipt" => ResponseBody::Json("DeveloperBillCreditResponse"), "401": "Rejected cloud API key" => ERR, "403": "Active paid subscription required" => ERR, "409": "Requested credit exceeds available cleared earnings" => ERR, "422": "Invalid credit amount" => ERR],
        contract_only false, mailbox_origin false,
        "Apply cleared developer earnings as a billing credit on this account's LastDB Cloud subscription";
    MailboxUploadRoute: Post MAILBOX_UPLOAD_PATH, "mailboxUpload",
        Json(MailboxUploadRequest) => MailboxUploadResponse, auth Bearer, path_params [],
        responses ["200": "Presigned PUT for that one key" => ResponseBody::Json("MailboxUploadResponse"), "400": "invalid address, sha256, size, or kind" => ERR, "401": "unauthorized credentials" => ERR, "403": "currently paid account required (PAID_ACCOUNT_REQUIRED), or live d/<address> belongs to another account" => ERR, "409": "already_exists: m/<address> is write-once and already exists" => ERR, "413": "size exceeds the kind cap (mailbox 64 KiB, deliver 10 MiB)" => ERR, "429": "rate_limited with field quota.bytes, or the account rate limit" => ERR],
        contract_only true, mailbox_origin false,
        "Presign one mailbox or deliver upload";
    MailboxVoucherRoute: Post MAILBOX_VOUCHER_PATH, "mailboxVoucher",
        Json(MailboxVoucherRequest) => MailboxVoucherResponse, auth Bearer, path_params [],
        responses ["200": "Stored voucher hash, bound address, and end time" => ResponseBody::Json("MailboxVoucherResponse"), "400": "invalid voucher_hash, address, or ends_at_ms" => ERR, "401": "unauthorized credentials" => ERR, "403": "currently paid account required (PAID_ACCOUNT_REQUIRED)" => ERR, "429": "rate_limited with field quota.bytes, or the account rate limit" => ERR],
        contract_only true, mailbox_origin false,
        "Register one invite upload voucher";
    MailboxInviteUploadRoute: Post MAILBOX_INVITE_UPLOAD_PATH, "mailboxInviteUpload",
        Json(MailboxInviteUploadRequest) => MailboxUploadResponse, auth None, path_params [],
        responses ["200": "Presigned PUT for that one mailbox key" => ResponseBody::Json("MailboxUploadResponse"), "400": "invalid voucher, address, sha256, or size" => ERR, "403": "unknown, expired, already used, or wrong-address voucher" => ERR, "409": "already_exists: m/<address> is write-once and already exists" => ERR, "413": "size exceeds 64 KiB" => ERR, "429": "rate_limited: per-IP rate limit or registering account quota.bytes" => ERR],
        contract_only true, mailbox_origin false,
        "Presign one invite request upload";
    MailboxPublicReadRoute: Get "/m/{address}", "mailboxPublicRead",
        None(NoRequest) => NoRequest, auth None, path_params [ADDRESS],
        responses ["200": "Sealed object bytes" => BIN, "404": "No object at this address" => EMPTY],
        contract_only true, mailbox_origin true,
        "Public GET of one mailbox object";
    DeliverPublicReadRoute: Get "/d/{address}", "deliverPublicRead",
        None(NoRequest) => NoRequest, auth None, path_params [ADDRESS],
        responses ["200": "Sealed object bytes" => BIN, "404": "No object at this address" => EMPTY],
        contract_only true, mailbox_origin true,
        "Public GET of one deliver object";
    RegistryPublishRoute: Post REGISTRY_APPS_PATH, "registryPublish",
        Json(PublishAppRequest) => PublishAppResponse, auth Bearer, path_params [],
        responses ["200": "App release listed" => ResponseBody::Json("PublishAppResponse"), "401": "Rejected developer API key" => ERR, "403": "Paid subscription required" => ERR, "409": "Stale publisher key or conflicting listing" => ERR],
        contract_only false, mailbox_origin false,
        "Publish a signed app interface release to the registry";
    RegistryInspectRoute: Get REGISTRY_APP_PATH_TEMPLATE, "registryInspect",
        None(NoRequest) => OwnerAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Owner app metadata and interfaces" => ResponseBody::Json("OwnerAppResponse"), "401": "Rejected developer API key" => ERR, "404": "App not found or not owned by caller" => ERR],
        contract_only false, mailbox_origin false,
        "Inspect owned app metadata, private list prefix, and published interfaces";
    RegistryWithdrawRoute: Post REGISTRY_APP_WITHDRAW_PATH_TEMPLATE, "registryWithdraw",
        Json(WithdrawAppRequest) => WithdrawAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Withdrawal confirmation" => ResponseBody::Json("WithdrawAppResponse"), "401": "Rejected developer API key" => ERR, "404": "Listing not found" => ERR],
        contract_only false, mailbox_origin false,
        "Withdraw a published app release from a channel and API version";
    RegistryRevokeRoute: Post REGISTRY_APP_REVOKE_PATH_TEMPLATE, "registryRevoke",
        Json(SignedAppRevocation) => RevokeAppResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Revocation confirmation" => ResponseBody::Json("RevokeAppResponse"), "401": "Rejected developer API key" => ERR, "403": "Root owner key required" => ERR, "404": "App not found" => ERR, "409": "Stale publisher key" => ERR],
        contract_only false, mailbox_origin false,
        "Submit a root-signed app release or key revocation";
    RegistryUploadTarballRoute: Post REGISTRY_APP_TARBALLS_PATH_TEMPLATE, "registryUploadTarball",
        Json(UploadTarballRequest) => UploadTarballResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Tarball uploaded" => ResponseBody::Json("UploadTarballResponse"), "401": "Rejected developer API key" => ERR, "403": "Paid subscription required or scope mismatch" => ERR, "409": "Stale publisher key or conflicting tarball digest" => ERR, "413": "Tarball exceeds 5 MiB limit or archive limits" => ERR],
        contract_only false, mailbox_origin false,
        "Upload a publisher-signed immutable source tarball for an app commit";
    RegistryRotateKeyRoute: Post REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE, "registryRotateKey",
        Json(RotateAppKeyRequest) => RotateAppKeyResponse, auth Bearer, path_params [APP_ID],
        responses ["200": "Rotated root publisher key confirmation" => ResponseBody::Json("RotateAppKeyResponse"), "400": "Invalid key or rotation signature" => ERR, "401": "Rejected developer API key" => ERR, "403": "Root owner key required" => ERR, "404": "App not found" => ERR, "409": "Stale publisher key" => ERR],
        contract_only false, mailbox_origin false,
        "Rotate the root publisher key for an owned app";
    RegistryHealthRoute: Get REGISTRY_HEALTH_PATH, "registryHealth",
        None(NoRequest) => RegistryHealthResponse, auth None, path_params [],
        responses ["200": "Registry environment and deployed revision" => ResponseBody::Json("RegistryHealthResponse")],
        contract_only false, mailbox_origin false,
        "Check app registry API health, active environment, and deployed commit";
    RegistryListRoute: Get REGISTRY_LIST_PATH_TEMPLATE, "registryList",
        None(NoRequest) => InterfaceListDoc, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch signed public app interface list" => ResponseBody::Json("InterfaceListDoc"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch signed public app interface list";
    RegistryListSigRoute: Get "/v1/lists/{channel}/api/{api_version}.json.sig", "registryListSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch Ed25519 signature envelope for public app interface list" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch Ed25519 signature envelope for public app interface list";
    RegistryPrivateListRoute: Get REGISTRY_PRIVATE_LIST_PATH_TEMPLATE, "registryPrivateList",
        None(NoRequest) => InterfaceListDoc, auth None, path_params [PREFIX, CHANNEL, API_VERSION],
        responses ["200": "Fetch signed private app interface list" => ResponseBody::Json("InterfaceListDoc"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch signed private app interface list";
    RegistryPrivateListSigRoute: Get "/v1/lists/private/{prefix}/{channel}/api/{api_version}.json.sig", "registryPrivateListSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [PREFIX, CHANNEL, API_VERSION],
        responses ["200": "Fetch Ed25519 signature envelope for private app interface list" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch Ed25519 signature envelope for private app interface list";
    RegistryReleaseListRoute: Get REGISTRY_RELEASE_LIST_PATH_TEMPLATE, "registryReleaseList",
        None(NoRequest) => VersionedInterfaceListDoc, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch diagnostic versioned release catalogue" => ResponseBody::Json("VersionedInterfaceListDoc"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch diagnostic versioned release catalogue";
    RegistryReleaseListSigRoute: Get "/v1/lists/{channel}/api/{api_version}/releases.json.sig", "registryReleaseListSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch diagnostic catalogue signature" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch diagnostic catalogue signature";
    RegistryPrivateReleaseListRoute: Get REGISTRY_PRIVATE_RELEASE_LIST_PATH_TEMPLATE, "registryPrivateReleaseList",
        None(NoRequest) => VersionedInterfaceListDoc, auth None, path_params [PREFIX, CHANNEL, API_VERSION],
        responses ["200": "Fetch diagnostic versioned release catalogue" => ResponseBody::Json("VersionedInterfaceListDoc"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch diagnostic versioned release catalogue";
    RegistryPrivateReleaseListSigRoute: Get "/v1/lists/private/{prefix}/{channel}/api/{api_version}/releases.json.sig", "registryPrivateReleaseListSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [PREFIX, CHANNEL, API_VERSION],
        responses ["200": "Fetch diagnostic catalogue signature" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch diagnostic catalogue signature";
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
    RegistryRankRoute: Get REGISTRY_RANK_PATH_TEMPLATE, "registryRank",
        None(NoRequest) => RankDocumentDto, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch signed app and schema dependency rank document" => ResponseBody::Json("RankDocumentDto"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch signed app and schema dependency rank document";
    RegistryRankSigRoute: Get "/v1/rank/{channel}/api/{api_version}.json.sig", "registryRankSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [CHANNEL, API_VERSION],
        responses ["200": "Fetch Ed25519 signature envelope for rank document" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch Ed25519 signature envelope for rank document";
    NodeListRoute: Get NODE_LIST_PATH_TEMPLATE, "nodeList",
        None(NoRequest) => NodeList, auth None, path_params [NODE_CHANNEL, TARGET],
        responses ["200": "Fetch signed LastDB node release list" => ResponseBody::Json("NodeList"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch signed LastDB node release list";
    NodeListSigRoute: Get "/v1/node/{channel}/{target}.json.sig", "nodeListSig",
        None(NoRequest) => IndexSignatureEnvelope, auth None, path_params [NODE_CHANNEL, TARGET],
        responses ["200": "Fetch Ed25519 signature envelope for node release list" => ResponseBody::Json("IndexSignatureEnvelope"), "403": "Object absent or inaccessible" => EMPTY, "404": "Object absent" => EMPTY],
        contract_only false, mailbox_origin false,
        "Fetch Ed25519 signature envelope for node release list";
}
