//! Forward-compatible v2 registry entry inspection and quarantine helpers.

use crate::{valid_app_id, Access, Dependencies, ListEntry, PublisherDelegation};
use serde_json::{Map, Value};
use std::collections::HashSet;

const KNOWN_ENTRY_FIELDS: &[&str] = &[
    "app_id",
    "channel",
    "app_version",
    "source",
    "sha",
    "api_version",
    "lastdb_build",
    "outbox_format_version",
    "publisher_account",
    "publisher_key",
    "publisher_sig",
    "publisher_delegation",
    "status",
    "published_at",
    "audience",
    "access",
    "dependencies",
    "indexers",
    "indexer",
    "description",
];

const KNOWN_DELEGATION_FIELDS: &[&str] = &["delegate_key", "app_id", "root_sig"];
const KNOWN_ACCESS_FIELDS: &[&str] = &["read", "write", "extensions"];

/// One v2 catalogue entry quarantined because it carries unknown fields or an
/// unrecognized future field shape that this build cannot verify.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncompatibleEntry {
    /// The app id declared by the entry.
    pub app_id: String,
    /// The SemVer app version declared by the entry, when present.
    pub app_version: Option<String>,
    /// True when the quarantined entry appeared in the current `apps` array
    /// rather than only the historical `releases` array.
    pub in_apps: bool,
    /// Human-readable explanation of why the entry was quarantined.
    pub reason: String,
}

enum EntryOutcome {
    Verified(Box<ListEntry>),
    Incompatible(IncompatibleEntry),
}

enum FieldCheck {
    Valid,
    FutureShape,
    Invalid,
}

type DecodedV2 = (Vec<ListEntry>, Vec<ListEntry>, Vec<IncompatibleEntry>);

pub(crate) fn decode_v2_entries(
    raw_apps: &[Value],
    raw_releases: &[Value],
    channel: &str,
    api_version: u32,
    validate: impl Fn(&ListEntry) -> Result<(), String>,
) -> Result<DecodedV2, String> {
    let mut seen_apps = HashSet::new();
    let mut apps = Vec::with_capacity(raw_apps.len());
    let mut incompatible = Vec::new();
    for value in raw_apps {
        match inspect_v2_entry(value, channel, api_version, true, &validate)? {
            EntryOutcome::Verified(entry) => {
                if !seen_apps.insert(entry.app_id.clone()) {
                    return Err("registry list has an invalid or duplicate app entry".into());
                }
                apps.push(*entry);
            }
            EntryOutcome::Incompatible(inc) => {
                if !seen_apps.insert(inc.app_id.clone()) {
                    return Err("registry list has an invalid or duplicate app entry".into());
                }
                record_incompatible(&mut incompatible, inc);
            }
        }
    }

    let mut releases = Vec::with_capacity(raw_releases.len());
    let mut seen_releases = HashSet::new();
    for value in raw_releases {
        match inspect_v2_entry(value, channel, api_version, false, &validate)? {
            EntryOutcome::Verified(entry) => {
                if !seen_apps.contains(&entry.app_id) {
                    return Err("release history names an unlisted app".into());
                }
                if !seen_releases.insert((entry.app_id.clone(), entry.app_version.clone())) {
                    return Err("registry release history contains duplicate versions".into());
                }
                releases.push(*entry);
            }
            EntryOutcome::Incompatible(inc) => {
                if !seen_apps.contains(&inc.app_id) {
                    return Err("release history names an unlisted app".into());
                }
                let Some(version) = inc.app_version.clone() else {
                    return Err("registry list has an invalid app entry".into());
                };
                if !seen_releases.insert((inc.app_id.clone(), version)) {
                    return Err("registry release history contains duplicate versions".into());
                }
                record_incompatible(&mut incompatible, inc);
            }
        }
    }
    Ok((apps, releases, incompatible))
}

fn record_incompatible(entries: &mut Vec<IncompatibleEntry>, inc: IncompatibleEntry) {
    if let Some(existing) = entries
        .iter_mut()
        .find(|old| old.app_id == inc.app_id && old.app_version == inc.app_version)
    {
        existing.in_apps |= inc.in_apps;
    } else {
        entries.push(inc);
    }
}

fn inspect_v2_entry(
    raw_entry: &Value,
    channel: &str,
    api_version: u32,
    in_apps: bool,
    validate: impl FnOnce(&ListEntry) -> Result<(), String>,
) -> Result<EntryOutcome, String> {
    let Some(obj) = raw_entry.as_object() else {
        return Err("registry list has an invalid app entry".into());
    };
    let Some(app_id) = obj.get("app_id").and_then(Value::as_str) else {
        return Err("registry list has an invalid app entry".into());
    };
    let Some(entry_channel) = obj.get("channel").and_then(Value::as_str) else {
        return Err("registry list has an invalid app entry".into());
    };
    let Some(entry_api) = obj.get("api_version").and_then(Value::as_u64) else {
        return Err("registry list has an invalid app entry".into());
    };
    let Some(status) = obj.get("status").and_then(Value::as_str) else {
        return Err("registry list has an invalid app entry".into());
    };
    if !valid_app_id(app_id)
        || entry_channel != channel
        || entry_api != u64::from(api_version)
        || status != "listed"
    {
        return Err("registry list has an invalid app entry".into());
    }
    let app_version = match obj.get("app_version") {
        Some(Value::String(v)) if crate::valid_app_version(v) => Some(v.clone()),
        None if in_apps => None,
        _ => return Err("registry list has an invalid app entry".into()),
    };

    let app_id = app_id.to_owned();
    let unknown_fields = unknown_field_names(obj);
    let has_unknown = !unknown_fields.is_empty();

    match serde_json::from_value::<ListEntry>(raw_entry.clone()) {
        Ok(entry) => match validate(&entry) {
            Ok(()) => Ok(EntryOutcome::Verified(Box::new(entry))),
            Err(err) if has_unknown => Ok(EntryOutcome::Incompatible(IncompatibleEntry {
                app_id,
                app_version: Some(entry.app_version),
                in_apps,
                reason: format!(
                    "entry carries unknown field(s) ({}) and could not be verified by this build: {err}",
                    unknown_fields.join(", ")
                ),
            })),
            Err(err) => Err(err),
        },
        Err(de_err) if has_unknown => Ok(EntryOutcome::Incompatible(IncompatibleEntry {
            app_id,
            app_version,
            in_apps,
            reason: format!(
                "entry carries unknown field(s) ({}) that this build cannot parse: {de_err}",
                unknown_fields.join(", ")
            ),
        })),
        Err(de_err) if has_unrecognized_future_field_shape(obj) => {
            Ok(EntryOutcome::Incompatible(IncompatibleEntry {
                app_id,
                app_version,
                in_apps,
                reason: format!(
                    "entry uses a newer registry field shape that this build cannot parse: {de_err}"
                ),
            }))
        }
        Err(de_err) => Err(format!("invalid registry list: {de_err}")),
    }
}

fn unknown_field_names(obj: &Map<String, Value>) -> Vec<String> {
    let mut unknown = Vec::new();
    for key in obj.keys() {
        if !KNOWN_ENTRY_FIELDS.contains(&key.as_str()) {
            unknown.push(key.clone());
        }
    }
    if let Some(Value::Object(delegation)) = obj.get("publisher_delegation") {
        for key in delegation.keys() {
            if !KNOWN_DELEGATION_FIELDS.contains(&key.as_str()) {
                unknown.push(format!("publisher_delegation.{key}"));
            }
        }
    }
    if let Some(Value::Object(access)) = obj.get("access") {
        for key in access.keys() {
            if !KNOWN_ACCESS_FIELDS.contains(&key.as_str()) {
                unknown.push(format!("access.{key}"));
            }
        }
    }
    unknown.sort();
    unknown
}

fn core_known_fields_present_and_typed(obj: &Map<String, Value>) -> bool {
    const REQUIRED_STRINGS: &[&str] = &[
        "app_id",
        "channel",
        "app_version",
        "source",
        "sha",
        "lastdb_build",
        "publisher_account",
        "publisher_key",
        "publisher_sig",
        "status",
        "published_at",
    ];
    REQUIRED_STRINGS
        .iter()
        .all(|field| obj.get(*field).is_some_and(Value::is_string))
        && obj.get("api_version").is_some_and(Value::is_u64)
}

fn access_has_future_shape(value: &Value) -> bool {
    let Some(acc) = value.as_object() else {
        return false;
    };
    let Some(read) = acc.get("read") else {
        return false;
    };
    let Some(write) = acc.get("write") else {
        return false;
    };
    let Some(extensions) = acc.get("extensions") else {
        return false;
    };
    read.is_array()
        || read.is_object()
        || write.is_array()
        || write.is_object()
        || extensions.is_object()
        || extensions.is_array()
}

fn check_optional_field(
    obj: &Map<String, Value>,
    name: &str,
    matches_current: impl FnOnce(&Value) -> bool,
    matches_future: impl FnOnce(&Value) -> bool,
) -> FieldCheck {
    let Some(value) = obj.get(name).filter(|v| !v.is_null()) else {
        return FieldCheck::Valid;
    };
    if matches_current(value) {
        FieldCheck::Valid
    } else if matches_future(value) {
        FieldCheck::FutureShape
    } else {
        FieldCheck::Invalid
    }
}

fn has_unrecognized_future_field_shape(obj: &Map<String, Value>) -> bool {
    if !core_known_fields_present_and_typed(obj) {
        return false;
    }
    let checks = [
        check_optional_field(
            obj,
            "dependencies",
            |v| serde_json::from_value::<Dependencies>(v.clone()).is_ok(),
            |v| v.is_object() || v.is_array(),
        ),
        check_optional_field(
            obj,
            "publisher_delegation",
            |v| serde_json::from_value::<PublisherDelegation>(v.clone()).is_ok(),
            Value::is_array,
        ),
        check_optional_field(
            obj,
            "access",
            |v| serde_json::from_value::<Access>(v.clone()).is_ok(),
            access_has_future_shape,
        ),
        check_optional_field(
            obj,
            "indexers",
            |v| serde_json::from_value::<Vec<String>>(v.clone()).is_ok(),
            |v| v.is_object() || v.is_array(),
        ),
        check_optional_field(obj, "indexer", Value::is_boolean, |v| {
            v.is_object() || v.is_string()
        }),
        check_optional_field(obj, "audience", Value::is_string, |v| {
            v.is_object() || v.is_array()
        }),
        check_optional_field(
            obj,
            "outbox_format_version",
            |v| serde_json::from_value::<u32>(v.clone()).is_ok(),
            |v| v.is_object() || v.is_array() || v.is_string(),
        ),
    ];
    let mut found_future = false;
    for check in checks {
        match check {
            FieldCheck::Valid => {}
            FieldCheck::FutureShape => found_future = true,
            FieldCheck::Invalid => return false,
        }
    }
    found_future
}
