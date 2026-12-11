//! The one allowlist of anonymous usage events (docs/privacy.md, "Anonymous usage counts").
//!
//! The LastDB client builds every event through [`build`], and the LastDB Cloud
//! endpoint rejects every request that [`validate`] rejects. No field of an event
//! can hold free text: each property takes a value from a fixed list, a bucket,
//! or a bool. An unknown event, key or value is rejected. No I/O.

use serde_json::{json, Map, Value};

/// Largest accepted request body, in bytes.
pub const MAX_BODY_BYTES: usize = 2048;

/// Allowed `channel` values.
pub const CHANNELS: &[&str] = &["stable", "nightly", "dev"];
/// Allowed `os` values.
pub const OS_NAMES: &[&str] = &["macos", "linux"];
/// Allowed `arch` values.
pub const ARCHES: &[&str] = &["arm64", "x86_64"];

/// The values one property may take.
#[derive(Clone, Copy, Debug)]
pub enum Values {
    Bool,
    Enum(&'static [&'static str]),
}

/// One allowed property of one event.
#[derive(Clone, Copy, Debug)]
pub struct Prop {
    pub key: &'static str,
    pub values: Values,
}

/// One allowed event and its allowed properties. Every property is optional.
#[derive(Clone, Copy, Debug)]
pub struct EventSpec {
    pub name: &'static str,
    pub props: &'static [Prop],
}

const fn ev(name: &'static str, props: &'static [Prop]) -> EventSpec {
    EventSpec { name, props }
}

const fn en(key: &'static str, values: &'static [&'static str]) -> Prop {
    Prop {
        key,
        values: Values::Enum(values),
    }
}

const fn flag(key: &'static str) -> Prop {
    Prop {
        key,
        values: Values::Bool,
    }
}

/// Top-level command names for `command_failed`.
pub const COMMANDS: &[&str] = &[
    "setup", "dev", "app", "cloud", "backup", "upgrade", "home", "share", "pair", "other",
];
/// Error classes for `command_failed`.
pub const ERROR_CODES: &[&str] = &[
    "network",
    "auth",
    "payment",
    "permission",
    "not_found",
    "conflict",
    "invalid_input",
    "internal",
    "other",
];

/// Every event the client may send. The server rejects any other name.
pub const EVENTS: &[EventSpec] = &[
    ev("setup_started", &[]),
    ev("setup_done", &[flag("first_install")]),
    ev(
        "setup_failed",
        &[en(
            "stage",
            &["download", "service", "identity", "daemon_start", "other"],
        )],
    ),
    ev("dev_init", &[en("template", &["starter", "other"])]),
    ev(
        "dev_up",
        &[
            en("nodes", &["1", "2", "3+"]),
            en("preset", &["none", "org", "other"]),
        ],
    ),
    ev("dev_install", &[]),
    ev("dev_exec_ok", &[]),
    ev("dev_check_ok", &[]),
    ev(
        "dev_check_failed",
        &[en(
            "area",
            &["manifest", "schemas", "probe", "lockfile", "other"],
        )],
    ),
    ev("cloud_signup_started", &[]),
    ev("cloud_account_created", &[]),
    ev("cloud_checkout_started", &[]),
    ev("cloud_subscription_active", &[]),
    ev(
        "backup_snapshot_done",
        &[en("kind", &["first", "later", "erase_old"])],
    ),
    ev("restore_done", &[en("from", &["phrase", "device"])]),
    ev("app_publish_dry_run", &[flag("ok")]),
    ev(
        "app_publish",
        &[
            en("channel", &["next", "stable"]),
            en("audience", &["public", "private"]),
            flag("first_publish"),
        ],
    ),
    ev(
        "app_install",
        &[
            en("source", &["registry", "dev"]),
            en("audience", &["public", "private"]),
        ],
    ),
    ev("app_upgrade", &[]),
    ev("app_uninstall", &[]),
    ev(
        "share_link_created",
        &[en("role", &["read", "write", "submit", "other"])],
    ),
    ev("share_joined", &[]),
    ev("device_paired", &[]),
    ev("upgrade_applied", &[en("kind", &["auto", "manual"])]),
    ev("upgrade_rolled_back", &[]),
    ev(
        "command_failed",
        &[en("command", COMMANDS), en("code", ERROR_CODES)],
    ),
    ev(
        "daily_active",
        &[
            en("apps", &["0", "1", "2-5", "6+"]),
            en("databases", &["1", "2-5", "6+"]),
            en("shared_databases", &["0", "1+"]),
            flag("cloud"),
            flag("auto_upgrade"),
        ],
    ),
];

/// Why a body was rejected. The text names a field and a rule, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejected(pub String);

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Rejected {}

fn reject<T>(msg: impl Into<String>) -> Result<T, Rejected> {
    Err(Rejected(msg.into()))
}

/// Bucket for the number of installed apps.
#[must_use]
pub const fn apps_bucket(n: usize) -> &'static str {
    match n {
        0 => "0",
        1 => "1",
        2..=5 => "2-5",
        _ => "6+",
    }
}

/// Bucket for the number of databases (at least one exists).
#[must_use]
pub const fn databases_bucket(n: usize) -> &'static str {
    match n {
        0 | 1 => "1",
        2..=5 => "2-5",
        _ => "6+",
    }
}

/// Bucket for the number of shared databases.
#[must_use]
pub const fn shared_bucket(n: usize) -> &'static str {
    if n == 0 {
        "0"
    } else {
        "1+"
    }
}

/// Bucket for the number of dev nodes.
#[must_use]
pub const fn nodes_bucket(n: usize) -> &'static str {
    match n {
        0 | 1 => "1",
        2 => "2",
        _ => "3+",
    }
}

/// Find the spec of an event name.
#[must_use]
pub fn spec(name: &str) -> Option<&'static EventSpec> {
    EVENTS.iter().find(|e| e.name == name)
}

/// True for a lowercase hyphenated UUID of version 4 with the RFC 4122 variant.
#[must_use]
pub fn is_uuid_v4(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 36 {
        return false;
    }
    for (i, c) in b.iter().enumerate() {
        let ok = match i {
            8 | 13 | 18 | 23 => *c == b'-',
            14 => *c == b'4',
            19 => matches!(*c, b'8' | b'9' | b'a' | b'b'),
            _ => matches!(*c, b'0'..=b'9' | b'a'..=b'f'),
        };
        if !ok {
            return false;
        }
    }
    true
}

fn is_version(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.starts_with(|c: char| c.is_ascii_alphanumeric())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+'))
}

fn check_props(spec: &EventSpec, props: &Value) -> Result<(), Rejected> {
    let Some(map) = props.as_object() else {
        return reject("props is not an object");
    };
    for (key, value) in map {
        let Some(prop) = spec.props.iter().find(|p| p.key == key) else {
            return reject(format!("props key not allowed for {}", spec.name));
        };
        let ok = match prop.values {
            Values::Bool => value.is_boolean(),
            Values::Enum(list) => value.as_str().is_some_and(|v| list.contains(&v)),
        };
        if !ok {
            return reject(format!("props.{} has a value outside its list", prop.key));
        }
    }
    Ok(())
}

/// Check one request body against the allowlist. Exactly these keys are allowed:
/// `install_id`, `event`, `ts_ms`, `version`, `channel`, `os`, `os_major`, `arch`,
/// and optional `props`.
///
/// # Errors
/// Returns [`Rejected`] with the field and the rule for the first violation.
pub fn validate(body: &Value) -> Result<(), Rejected> {
    let Some(map) = body.as_object() else {
        return reject("body is not an object");
    };
    if body.to_string().len() > MAX_BODY_BYTES {
        return reject("body is too large");
    }
    const KEYS: &[&str] = &[
        "install_id",
        "event",
        "ts_ms",
        "version",
        "channel",
        "os",
        "os_major",
        "arch",
        "props",
    ];
    if map.keys().any(|k| !KEYS.contains(&k.as_str())) {
        return reject("unknown top-level key");
    }
    if !map
        .get("install_id")
        .and_then(Value::as_str)
        .is_some_and(is_uuid_v4)
    {
        return reject("install_id is not a UUID v4");
    }
    let Some(spec) = map.get("event").and_then(Value::as_str).and_then(spec) else {
        return reject("event is not allowed");
    };
    if map.get("ts_ms").is_none_or(|v| v.as_u64().is_none()) {
        return reject("ts_ms is not an unsigned integer");
    }
    if !map
        .get("version")
        .and_then(Value::as_str)
        .is_some_and(is_version)
    {
        return reject("version is not a version string");
    }
    for (key, list) in [("channel", CHANNELS), ("os", OS_NAMES), ("arch", ARCHES)] {
        if !map
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|v| list.contains(&v))
        {
            return reject(format!("{key} is outside its list"));
        }
    }
    if map
        .get("os_major")
        .and_then(Value::as_u64)
        .is_none_or(|n| n >= 1000)
    {
        return reject("os_major is not a small integer");
    }
    match map.get("props") {
        None => Ok(()),
        Some(props) => check_props(spec, props),
    }
}

/// The environment of one process: everything an envelope needs besides the event.
#[derive(Clone, Debug)]
pub struct Envelope<'a> {
    pub install_id: &'a str,
    pub ts_ms: u64,
    pub version: &'a str,
    pub channel: &'a str,
    pub os: &'a str,
    pub os_major: u64,
    pub arch: &'a str,
}

/// Build one validated request body. `props` is a list of `(key, value)` pairs.
///
/// # Errors
/// Returns [`Rejected`] when the result would not pass [`validate`].
pub fn build(env: &Envelope<'_>, event: &str, props: &[(&str, Value)]) -> Result<Value, Rejected> {
    let mut body = json!({
        "install_id": env.install_id,
        "event": event,
        "ts_ms": env.ts_ms,
        "version": env.version,
        "channel": env.channel,
        "os": env.os,
        "os_major": env.os_major,
        "arch": env.arch,
    });
    if !props.is_empty() {
        let map: Map<String, Value> = props
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        body["props"] = Value::Object(map);
    }
    validate(&body)?;
    Ok(body)
}
