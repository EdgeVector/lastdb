//! Generic opaque mailbox operations. Application protocols belong to the caller.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// `POST /v1/x/mailbox`, requiring the mailbox extension. Fields depend on action.
#[derive(Clone, Serialize, Deserialize)]
pub struct MailboxRequest {
    pub action: String,
    #[serde(flatten)]
    pub fields: Map<String, Value>,
}

/// Successful generic mailbox result. Secrets are never formatted through Debug.
#[derive(Clone, Serialize, Deserialize)]
pub struct MailboxReply {
    pub ok: bool,
    #[serde(flatten)]
    pub fields: Map<String, Value>,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for MailboxRequest {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "MailboxRequest".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object", "required": ["action"], "additionalProperties": true,
            "properties": {"action": {"type": "string", "enum": [
                "identity", "sign", "verify", "seal", "open", "register_voucher", "upload", "fetch"
            ]}, "environment": {"type": "string", "enum": ["dev", "prod"]}}
        })
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for MailboxReply {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "MailboxReply".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({"type":"object", "required":["ok"], "additionalProperties":true,
            "properties":{"ok":{"type":"boolean"}}})
    }
}
