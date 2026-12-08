//! Raw v2 registry list parsing and forward-compatible `key_rotations` quarantine helpers.

use crate::rotation::validate_canonical_key;
use crate::tarball::valid_rfc3339;
use crate::{
    canonicalize, valid_app_id, verify, verify_key_rotation, SignedAppKeyRotation,
    APP_KEY_ROTATION_KIND, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde_json::{Map, Value};

const KNOWN_ENVELOPE_FIELDS: &[&str] = &[
    "app_id",
    "old_publisher_key",
    "new_publisher_key",
    "statement",
    "old_sig",
    "rotated_at",
];
const KNOWN_STATEMENT_FIELDS: &[&str] =
    &["kind", "app_id", "old_publisher_key", "new_publisher_key"];

pub(crate) type FutureRotation = (String, String, String);

pub(crate) struct RawListDoc {
    pub list_version: u32,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: Option<String>,
    pub environment: Option<String>,
    pub seq: u64,
    pub apps: Vec<Value>,
    pub releases: Vec<Value>,
    pub tarballs: Map<String, Value>,
    pub revocations: Vec<Value>,
    pub key_rotations: Vec<Value>,
}

pub(crate) fn parse_raw_list_doc(bytes: &[u8]) -> Result<RawListDoc, String> {
    let invalid = |msg: &str| format!("invalid registry list: {msg}");
    let root: Value = serde_json::from_slice(bytes).map_err(|e| invalid(&e.to_string()))?;
    let obj = root
        .as_object()
        .ok_or_else(|| invalid("expected JSON object"))?;
    let parse_u32 = |key: &str| -> Result<u32, String> {
        let n = obj
            .get(key)
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid(key))?;
        u32::try_from(n).map_err(|_| invalid(key))
    };
    let parse_opt_str = |key: &str| -> Result<Option<String>, String> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(_) => Err(invalid(key)),
        }
    };
    let parse_opt_array = |key: &str| -> Result<Vec<Value>, String> {
        match obj.get(key) {
            None => Ok(Vec::new()),
            Some(Value::Array(arr)) => Ok(arr.clone()),
            Some(_) => Err(invalid(key)),
        }
    };
    let tarballs = match obj.get("tarballs") {
        None => Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => return Err(invalid("tarballs")),
    };
    Ok(RawListDoc {
        list_version: parse_u32("list_version")?,
        channel: obj
            .get("channel")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("channel"))?
            .to_owned(),
        api_version: parse_u32("api_version")?,
        generated_at: obj
            .get("generated_at")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("generated_at"))?
            .to_owned(),
        expires_at: parse_opt_str("expires_at")?,
        environment: parse_opt_str("environment")?,
        seq: obj
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("seq"))?,
        apps: obj
            .get("apps")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("apps"))?
            .clone(),
        releases: parse_opt_array("releases")?,
        tarballs,
        revocations: parse_opt_array("revocations")?,
        key_rotations: parse_opt_array("key_rotations")?,
    })
}

pub(crate) fn inspect_v2_rotations(
    raw_rotations: &[Value],
) -> Result<(Vec<SignedAppKeyRotation>, Vec<FutureRotation>), String> {
    let mut verified = Vec::with_capacity(raw_rotations.len());
    let mut future = Vec::new();
    for raw in raw_rotations {
        let Some(rot_obj) = raw.as_object() else {
            return Err("invalid registry list: key_rotation must be an object".into());
        };
        match serde_json::from_value::<SignedAppKeyRotation>(raw.clone()) {
            Ok(rot)
                if rot
                    .statement
                    .kind
                    .as_deref()
                    .is_none_or(|k| k == APP_KEY_ROTATION_KIND) =>
            {
                verify_key_rotation(&rot)?;
                verified.push(rot);
            }
            Ok(rot)
                if rot
                    .statement
                    .kind
                    .as_deref()
                    .is_some_and(|k| k.starts_with("lastdb:app-key-rotation:v")) =>
            {
                future.push(verify_future_rotation(
                    rot_obj,
                    "newer key rotation statement version",
                )?);
            }
            Ok(rot) => {
                return Err(format!(
                    "unsupported key rotation statement kind '{}'",
                    rot.statement.kind.unwrap_or_default()
                ));
            }
            Err(de_err) => {
                future.push(verify_future_rotation(rot_obj, &de_err.to_string())?);
            }
        }
    }
    Ok((verified, future))
}

fn str_field<'a>(obj: &'a Map<String, Value>, key: &str, detail: &str) -> Result<&'a str, String> {
    obj.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("invalid registry key rotation: {detail}"))
}

fn verify_future_rotation(
    rot_obj: &Map<String, Value>,
    detail: &str,
) -> Result<FutureRotation, String> {
    let invalid = || format!("invalid registry key rotation: {detail}");
    let app_id = str_field(rot_obj, "app_id", detail)?;
    let old_key = str_field(rot_obj, "old_publisher_key", detail)?;
    let new_key = str_field(rot_obj, "new_publisher_key", detail)?;
    let old_sig = str_field(rot_obj, "old_sig", detail)?;
    let rotated_at = str_field(rot_obj, "rotated_at", detail)?;
    if !valid_app_id(app_id) || old_key == new_key || !valid_rfc3339(rotated_at) {
        return Err(invalid());
    }
    let old_vk = validate_canonical_key(old_key, "old_publisher_key")?;
    validate_canonical_key(new_key, "new_publisher_key")?;
    let stmt_val = rot_obj.get("statement").ok_or_else(invalid)?;
    let stmt = stmt_val.as_object().ok_or_else(invalid)?;
    if str_field(stmt, "app_id", detail)? != app_id
        || str_field(stmt, "new_publisher_key", detail)? != new_key
    {
        return Err(invalid());
    }
    if let Some(stmt_old) = stmt.get("old_publisher_key").filter(|v| !v.is_null()) {
        if stmt_old.as_str() != Some(old_key) {
            return Err(invalid());
        }
    }
    let stmt_kind = match stmt.get("kind").filter(|v| !v.is_null()) {
        Some(val) => {
            let k = val.as_str().ok_or_else(invalid)?;
            if !k.starts_with("lastdb:app-key-rotation:v") {
                return Err(invalid());
            }
            Some(k)
        }
        None => None,
    };
    let has_future_delta = stmt_kind.is_some_and(|k| k != APP_KEY_ROTATION_KIND)
        || rot_obj
            .keys()
            .any(|k| !KNOWN_ENVELOPE_FIELDS.contains(&k.as_str()))
        || stmt
            .keys()
            .any(|k| !KNOWN_STATEMENT_FIELDS.contains(&k.as_str()));
    if !has_future_delta {
        return Err(invalid());
    }
    let raw_sig = BASE64.decode(old_sig).map_err(|_| invalid())?;
    let sig: [u8; SIGNATURE_LEN] = raw_sig.try_into().map_err(|_| invalid())?;
    let bytes = canonicalize(stmt_val).map_err(|_| invalid())?;
    verify(&old_vk, &sig, &bytes)
        .map_err(|_| format!("key rotation signature does not verify for {app_id}"))?;
    Ok((
        app_id.to_owned(),
        old_key.to_owned(),
        format!("key rotation uses a newer registry format ({detail})"),
    ))
}
