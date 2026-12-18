//! The one allowlist of anonymous usage events (docs/privacy.md, "Anonymous usage counts").
//!
//! The LastDB client builds every event through [`build`], and the LastDB Cloud
//! endpoint decodes every request as a [`UsageEvent`] and rejects every one that
//! [`validate`] rejects. No field of an event can hold free text: each property takes
//! a value from a fixed list, a bucket, or a bool. An unknown event, key or value is
//! rejected. No I/O.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
mod schema;

/// Largest accepted `os_major` value, exclusive.
pub const OS_MAJOR_LIMIT: u64 = 1000;
/// Longest accepted `version` string, in bytes.
pub const MAX_VERSION_BYTES: usize = 64;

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
    // No build at this commit sends the two share events or the `share` command name. They
    // stay in the list because released builds still send them and LastDB Cloud refuses an
    // event that is not listed.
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

/// One property value: a bool, or a word from the property's fixed list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum PropValue {
    Bool(bool),
    Word(String),
}

impl From<bool> for PropValue {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<&str> for PropValue {
    fn from(value: &str) -> Self {
        Self::Word(value.to_owned())
    }
}

/// The request body of `POST /v5/usage`: one event in its envelope. Its JSON Schema is
/// built from [`EVENTS`], [`CHANNELS`], [`OS_NAMES`] and [`ARCHES`] (see `schema.rs`), so
/// the contract document lists every allowed value and nothing restates the list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageEvent {
    pub install_id: String,
    pub event: String,
    pub ts_ms: u64,
    pub version: String,
    pub channel: String,
    pub os: String,
    pub os_major: u64,
    pub arch: String,
    /// Absent when the event has no properties.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub props: Option<BTreeMap<String, PropValue>>,
}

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
        && s.len() <= MAX_VERSION_BYTES
        && s.starts_with(|c: char| c.is_ascii_alphanumeric())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+'))
}

fn check_props(spec: &EventSpec, props: &BTreeMap<String, PropValue>) -> Result<(), Rejected> {
    for (key, value) in props {
        let Some(prop) = spec.props.iter().find(|p| p.key == key) else {
            return reject(format!("props key not allowed for {}", spec.name));
        };
        let ok = match (prop.values, value) {
            (Values::Bool, PropValue::Bool(_)) => true,
            (Values::Enum(list), PropValue::Word(v)) => list.contains(&v.as_str()),
            _ => false,
        };
        if !ok {
            return reject(format!("props.{} has a value outside its list", prop.key));
        }
    }
    Ok(())
}

/// Check one request body against the allowlist. Unknown keys and wrongly typed fields
/// are already refused when the body is decoded as a [`UsageEvent`].
///
/// # Errors
/// Returns [`Rejected`] with the field and the rule for the first violation.
pub fn validate(body: &UsageEvent) -> Result<(), Rejected> {
    if serde_json::to_vec(body).map_or(usize::MAX, |bytes| bytes.len()) > MAX_BODY_BYTES {
        return reject("body is too large");
    }
    if !is_uuid_v4(&body.install_id) {
        return reject("install_id is not a UUID v4");
    }
    let Some(spec) = spec(&body.event) else {
        return reject("event is not allowed");
    };
    if !is_version(&body.version) {
        return reject("version is not a version string");
    }
    for (key, value, list) in [
        ("channel", &body.channel, CHANNELS),
        ("os", &body.os, OS_NAMES),
        ("arch", &body.arch, ARCHES),
    ] {
        if !list.contains(&value.as_str()) {
            return reject(format!("{key} is outside its list"));
        }
    }
    if body.os_major >= OS_MAJOR_LIMIT {
        return reject("os_major is not a small integer");
    }
    match &body.props {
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
pub fn build(
    env: &Envelope<'_>,
    event: &str,
    props: &[(&str, PropValue)],
) -> Result<UsageEvent, Rejected> {
    let body = UsageEvent {
        install_id: env.install_id.to_owned(),
        event: event.to_owned(),
        ts_ms: env.ts_ms,
        version: env.version.to_owned(),
        channel: env.channel.to_owned(),
        os: env.os.to_owned(),
        os_major: env.os_major,
        arch: env.arch.to_owned(),
        props: (!props.is_empty()).then(|| {
            props
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect()
        }),
    };
    validate(&body)?;
    Ok(body)
}
