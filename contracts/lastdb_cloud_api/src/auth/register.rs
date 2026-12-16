//! Signed device registration and the `Idempotency-Key` rule.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::scalar::ShareEnvironment;

/// The request header that makes a create, a credit or a registration safe to send again.
///
/// 1 to 64 characters of `A-Z a-z 0-9 _ -`, chosen at random by the client for one
/// operation and sent again unchanged with each retry of it. For
/// [`IDEMPOTENCY_KEEP_SECS`] a completed operation returns its original success on a
/// repeat with the same key and bytes. Retry 503 with the same key and bytes. Different
/// bytes or an unresolved prior outcome return 409 `conflict`, field `idempotency_key`.
/// Reconcile the account before starting another operation. Never automatically retry
/// a conflict with a new key. Without the header each request is independent.
pub const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";
/// How long LastDB Cloud keeps the first reply of an `Idempotency-Key`, in seconds.
pub const IDEMPOTENCY_KEEP_SECS: u64 = 24 * 60 * 60;
/// The `field` of a refusal of an `Idempotency-Key` already used with another body, or one
/// that is malformed.
pub const IDEMPOTENCY_KEY_FIELD: &str = "idempotency_key";

/// True when `key` is a valid `Idempotency-Key` value.
#[must_use]
pub fn is_idempotency_key(key: &str) -> bool {
    (1..=64).contains(&key.len())
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The label a registration signature is made under, by the Unified signing rule:
/// `Ed25519(node key, "cloud.register" ‖ 0x00 ‖ message)`, the message of
/// [`register_message`].
pub const REGISTER_LABEL: &str = "cloud.register";
/// The clock window of a registration: `timestamp` within this many seconds of the service
/// clock. Outside it the refusal is 400 `invalid_request`, field `timestamp`, with the service
/// clock in the `Date` header.
pub const REGISTER_SKEW_SECS: u64 = 300;
/// How long LastDB Cloud remembers a registration nonce, in seconds: longer than the whole
/// clock window, so a signed registration is accepted at most once. A nonce seen again is 409
/// `conflict`, field `nonce`.
pub const REGISTER_NONCE_KEEP_SECS: u64 = 2 * REGISTER_SKEW_SECS + 60;

/// The message of a registration: the JSON (RFC 8785, JCS) of the five signed members, in this
/// order: `{"device_id":..,"environment":..,"nonce":..,"public_key":..,"timestamp":..}`.
///
/// Every member is a lowercase hex string, a UUID, `dev`/`prod` or an integer, so this
/// serialization is the canonical one.
#[must_use]
pub fn register_message(
    public_key: &str,
    device_id: &str,
    environment: ShareEnvironment,
    timestamp: i64,
    nonce: &str,
) -> Vec<u8> {
    #[derive(Serialize)]
    struct Message<'a> {
        device_id: &'a str,
        environment: ShareEnvironment,
        nonce: &'a str,
        public_key: &'a str,
        timestamp: i64,
    }
    serde_json::to_vec(&Message {
        device_id,
        environment,
        nonce,
        public_key,
        timestamp,
    })
    .unwrap_or_default()
}

/// The bytes a registration signature covers: `"cloud.register" ‖ 0x00 ‖ message`.
#[must_use]
pub fn register_signed_bytes(message: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(REGISTER_LABEL.len() + 1 + message.len());
    out.extend_from_slice(REGISTER_LABEL.as_bytes());
    out.push(0);
    out.extend_from_slice(message);
    out
}

/// Request body for `POST /v5/auth/cli/register`.
///
/// Signed by the node key under [`REGISTER_LABEL`] over [`register_message`] of
/// `public_key`, `device_id`, `environment`, `timestamp` and `nonce`. A request signed for one
/// environment (DEV) does not register at another (PROD), and LastDB Cloud accepts each nonce
/// once.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CliRegisterRequest {
    /// 64 lowercase hex Ed25519 verifying key of the node identity.
    pub public_key: String,
    /// Random UUIDv4 identifying this device, lowercase.
    pub device_id: String,
    /// The LastDB Cloud environment this registration is for. It must be the environment of
    /// the service that receives it (400 `invalid_request`, field `environment`).
    pub environment: ShareEnvironment,
    /// UTC Unix timestamp in seconds, within [`REGISTER_SKEW_SECS`] of the service clock.
    pub timestamp: i64,
    /// 32 lowercase hex characters: 16 random bytes, new for each registration.
    pub nonce: String,
    /// Standard base64 64-byte Ed25519 signature over [`register_signed_bytes`] of
    /// [`register_message`].
    pub signature: String,
}

impl CliRegisterRequest {
    /// The message this request's signature covers ([`register_message`]).
    #[must_use]
    pub fn message(&self) -> Vec<u8> {
        register_message(
            &self.public_key,
            &self.device_id,
            self.environment,
            self.timestamp,
            &self.nonce,
        )
    }

    /// The bytes this request's signature covers ([`register_signed_bytes`]).
    #[must_use]
    pub fn signed_bytes(&self) -> Vec<u8> {
        register_signed_bytes(&self.message())
    }
}

/// True when `nonce` is a registration nonce: 32 lowercase hex characters.
#[must_use]
pub fn is_register_nonce(nonce: &str) -> bool {
    nonce.len() == 32
        && nonce
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// 2xx response body for `POST /v5/auth/cli/register`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct CliRegisterResponse {
    /// The API key of this device. Opaque ([`super::is_api_key`]).
    pub api_key: String,
    /// 32 lowercase hex account id: SHA-256 of the node key, first 16 bytes.
    pub account_id: String,
}
