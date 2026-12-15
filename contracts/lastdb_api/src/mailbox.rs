//! `POST /app/v5/x/mailbox`: app-scoped signatures, sealed opaque objects and mailbox transport.
//!
//! The request is one closed object per action, selected by `action`. Each action has its
//! own reply type ([`MAILBOX_ACTION_REPLIES`]). Application protocols belong to the caller.
//! Types that can carry plaintext or a secret do not implement `Debug`.
// lint:file-size-ok one closed request and one reply per mailbox action, kept together

use serde::{Deserialize, Serialize};

use crate::define_literal_tag;
use crate::tags::ConstTrue;
use crate::unions::action_contract;

define_literal_tag!(int MailboxHeaderVersion = 1);

#[cfg(feature = "schema")]
mod schema_strings {
    const BASE64: &str = "^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$";

    macro_rules! string_schema {
        ($name:ident, $schema:tt) => {
            pub(crate) struct $name;

            impl schemars::JsonSchema for $name {
                fn inline_schema() -> bool {
                    true
                }

                fn schema_name() -> std::borrow::Cow<'static, str> {
                    stringify!($name).into()
                }

                fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
                    schemars::json_schema!($schema)
                }
            }
        };
    }

    string_schema!(Hex64, { "type": "string", "pattern": "^[0-9a-f]{64}$" });
    string_schema!(Purpose, {
        "type": "string", "minLength": 1, "maxLength": 80, "pattern": "^[A-Za-z0-9._-]+$"
    });
    string_schema!(Base64Field, {
        "type": "string", "minLength": 1, "maxLength": 2_097_152, "pattern": BASE64
    });
    string_schema!(Base64Object, {
        "type": "string", "minLength": 1, "maxLength": 87_384, "pattern": BASE64
    });
    string_schema!(Base64Any, { "type": "string", "pattern": BASE64 });
    string_schema!(NullableBase64, { "type": ["string", "null"], "pattern": BASE64 });
    string_schema!(NonEmpty, { "type": "string", "minLength": 1 });
    string_schema!(DecimalMillis, { "type": "string", "pattern": "^(0|[1-9][0-9]*)$" });
    string_schema!(StoredKey, { "type": "string", "pattern": "^[md]/" });
    string_schema!(AnyJson, {});
}

#[cfg(feature = "schema")]
use schema_strings::{
    AnyJson, Base64Any, Base64Field, Base64Object, DecimalMillis, Hex64, NonEmpty, NullableBase64,
    Purpose, StoredKey,
};

/// LastDB Cloud environment for a hosted mailbox action. Omitted: the explicit process environment, else the connected account's environment, else prod.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum MailboxEnvironment {
    Dev,
    Prod,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// Encrypted mailbox object kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum MailboxKind {
    Mailbox,
    /// A delivery object, on the wire `deliver`.
    #[serde(rename = "deliver")]
    DeliveryObject,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// Clear object header. seal authenticates it as associated data; open returns it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxHeader {
    /// Object header version. Always 1.
    pub version: MailboxHeaderVersion,
    pub kind: MailboxKind,
    /// The object address: 64 lowercase hex characters, not all zeros.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub address: String,
    /// Milliseconds since the Unix epoch as a canonical decimal string (no leading zeros). A header with 0 is refused.
    #[cfg_attr(feature = "schema", schemars(with = "DecimalMillis"))]
    pub issued_at_ms: String,
}

/// This node's app-scoped mailbox identity.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxIdentityRequest {
    pub action: MailboxActionIdentity,
}

/// Sign payload for the calling app and purpose.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxSignRequest {
    pub action: MailboxActionSign,
    /// Statement purpose: 1 to 80 ASCII letters, digits, '-', '_' or '.'.
    #[cfg_attr(feature = "schema", schemars(with = "Purpose"))]
    pub purpose: String,
    /// Any JSON value chosen by the app. Its JSON encoding must fit the signed statement cap.
    #[cfg_attr(feature = "schema", schemars(with = "AnyJson"))]
    pub payload: crate::AnyJson,
}

/// Verify a statement signed for the calling app and purpose.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxVerifyRequest {
    pub action: MailboxActionVerify,
    /// Statement purpose: 1 to 80 ASCII letters, digits, '-', '_' or '.'.
    #[cfg_attr(feature = "schema", schemars(with = "Purpose"))]
    pub purpose: String,
    /// A signed statement returned by sign. Canonical standard padded base64; a noncanonical encoding is refused.
    #[cfg_attr(feature = "schema", schemars(with = "Base64Field"))]
    pub statement: String,
}

/// Seal bytes for a recipient into a mailbox object.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxSealRequest {
    pub action: MailboxActionSeal,
    pub header: MailboxHeader,
    /// Recipient encryption key (X25519), 64 lowercase hex characters, not all zeros.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub recipient_key: String,
    /// The bytes to seal. The sealed object must fit 65536 bytes. Canonical standard padded base64; a noncanonical encoding is refused.
    #[cfg_attr(feature = "schema", schemars(with = "Base64Field"))]
    pub plaintext: String,
}

/// Open a mailbox object sealed to this node for the calling app.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxOpenRequest {
    pub action: MailboxActionOpen,
    /// A sealed mailbox object (at most 65536 bytes). Canonical standard padded base64; a noncanonical encoding is refused.
    #[cfg_attr(feature = "schema", schemars(with = "Base64Object"))]
    pub object: String,
}

/// Register a voucher with LastDB Cloud. Needs a connected paid account; environment must match it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxRegisterVoucherRequest {
    pub action: MailboxActionRegisterVoucher,
    #[cfg_attr(feature = "schema", schemars(with = "NonEmpty"))]
    pub voucher_hash: String,
    #[cfg_attr(feature = "schema", schemars(with = "NonEmpty"))]
    pub address: String,
    /// Voucher end, milliseconds since the Unix epoch.
    pub ends_at_ms: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "MailboxEnvironment"))]
    pub environment: Option<MailboxEnvironment>,
}

/// Store a sealed object in LastDB Cloud.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxUploadRequest {
    pub action: MailboxActionUpload,
    /// The sealed object to store. Canonical standard padded base64; a noncanonical encoding is refused.
    #[cfg_attr(feature = "schema", schemars(with = "Base64Field"))]
    pub object: String,
    /// Upload with this voucher instead of the connected paid account.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub voucher: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "MailboxEnvironment"))]
    pub environment: Option<MailboxEnvironment>,
}

/// Fetch a stored object from LastDB Cloud.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxFetchRequest {
    pub action: MailboxActionFetch,
    pub kind: MailboxKind,
    /// The object address: 64 lowercase hex characters, not all zeros.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub address: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "MailboxEnvironment"))]
    pub environment: Option<MailboxEnvironment>,
}

action_contract! {
    request {
        /// POST /app/v5/x/mailbox. Requires the mailbox extension. One closed object per action.
        #[derive(Clone, PartialEq)]
        pub enum MailboxRequest by "action" {
            Identity(MailboxIdentityRequest) = MailboxActionIdentity("identity") => MailboxIdentityReply as Identity,
            Sign(MailboxSignRequest) = MailboxActionSign("sign") => MailboxSignReply as Sign,
            Verify(MailboxVerifyRequest) = MailboxActionVerify("verify") => MailboxVerifyReply as Verify,
            Seal(MailboxSealRequest) = MailboxActionSeal("seal") => MailboxSealReply as Seal,
            Open(MailboxOpenRequest) = MailboxActionOpen("open") => MailboxOpenReply as Open,
            RegisterVoucher(MailboxRegisterVoucherRequest) = MailboxActionRegisterVoucher("register_voucher") => MailboxRegisterVoucherReply as RegisterVoucher,
            Upload(MailboxUploadRequest) = MailboxActionUpload("upload") => MailboxUploadReply as Upload,
            Fetch(MailboxFetchRequest) = MailboxActionFetch("fetch") => MailboxFetchReply as Fetch,
        }
    }
    /// `(action, request schema name, reply schema name)` for every mailbox action.
    pub const MAILBOX_ACTION_REPLIES -> MailboxReply;
}

/// identity reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxIdentityReply {
    pub ok: ConstTrue,
    /// This node's signing key (Ed25519), 64 lowercase hex characters.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub node_key: String,
    /// This node's encryption key (X25519 form of node_key), 64 lowercase hex characters.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub encryption_key: String,
    /// This device's id, 64 lowercase hex characters.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub device_id: String,
    pub environment: MailboxEnvironment,
}

/// sign reply.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxSignReply {
    pub ok: ConstTrue,
    /// The canonical signed statement. Canonical standard padded base64.
    #[cfg_attr(feature = "schema", schemars(with = "Base64Field"))]
    pub statement: String,
}

/// verify reply.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxVerifyReply {
    pub ok: ConstTrue,
    /// The signer's node key, 64 lowercase hex characters.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub signer: String,
    /// The signed JSON value.
    #[cfg_attr(feature = "schema", schemars(with = "AnyJson"))]
    pub payload: crate::AnyJson,
}

/// seal reply.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxSealReply {
    pub ok: ConstTrue,
    /// The sealed mailbox object. Canonical standard padded base64.
    #[cfg_attr(feature = "schema", schemars(with = "Base64Object"))]
    pub object: String,
}

/// open reply.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxOpenReply {
    pub ok: ConstTrue,
    pub header: MailboxHeader,
    /// The opened bytes, standard base64 as the sender sealed them (may be empty).
    #[cfg_attr(feature = "schema", schemars(with = "Base64Any"))]
    pub plaintext: String,
}

/// register_voucher reply.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxRegisterVoucherReply {
    pub ok: ConstTrue,
}

/// upload reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxUploadReply {
    pub ok: ConstTrue,
    /// Stored object key: m/<address> or d/<address>.
    #[cfg_attr(feature = "schema", schemars(with = "StoredKey"))]
    pub key: String,
    /// Lowercase hex SHA-256 of the stored bytes.
    #[cfg_attr(feature = "schema", schemars(with = "Hex64"))]
    pub sha256: String,
    /// Stored byte count.
    pub size: u64,
}

/// fetch reply.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct MailboxFetchReply {
    pub ok: ConstTrue,
    /// The stored object, standard base64; null when no object is stored at the address.
    #[cfg_attr(feature = "schema", schemars(with = "NullableBase64"))]
    pub object: Option<String>,
}

/// Successful POST /app/v5/x/mailbox reply. The shape follows the request action; the reply
/// carries no action field. seal and fetch replies have the same fields, so a client parses
/// the reply type of the action it sent ([`MAILBOX_ACTION_REPLIES`]) rather than this union.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum MailboxReply {
    Identity(MailboxIdentityReply),
    Sign(MailboxSignReply),
    Verify(MailboxVerifyReply),
    Seal(MailboxSealReply),
    Open(MailboxOpenReply),
    RegisterVoucher(MailboxRegisterVoucherReply),
    Upload(MailboxUploadReply),
    Fetch(MailboxFetchReply),
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for MailboxReply {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "MailboxReply".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::MailboxReply").into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // anyOf, not oneOf: a seal reply also matches the fetch reply.
        let branches = vec![
            generator.subschema_for::<MailboxIdentityReply>().to_value(),
            generator.subschema_for::<MailboxSignReply>().to_value(),
            generator.subschema_for::<MailboxVerifyReply>().to_value(),
            generator.subschema_for::<MailboxSealReply>().to_value(),
            generator.subschema_for::<MailboxOpenReply>().to_value(),
            generator
                .subschema_for::<MailboxRegisterVoucherReply>()
                .to_value(),
            generator.subschema_for::<MailboxUploadReply>().to_value(),
            generator.subschema_for::<MailboxFetchReply>().to_value(),
        ];
        schemars::Schema::try_from(serde_json::json!({
            "description": "Successful POST /app/v5/x/mailbox reply. The shape follows the request action; the reply carries no action field.",
            "x-lastdb-keep-any-of": true,
            "anyOf": branches
        }))
        .expect("a union schema is a JSON object")
    }
}
