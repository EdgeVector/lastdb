//! Forward-compatible v2 registry entry inspection and quarantine helpers.

use crate::{valid_app_id, ListEntry, RegistryTarballMeta};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};

#[path = "list_compat_shapes.rs"]
mod shapes;

pub(crate) use shapes::{check_release_identities, validate_entry_fields};
use shapes::{
    core_known_fields_present_and_typed, has_unrecognized_future_field_shape,
    optional_fields_allow_quarantine, KNOWN_ACCESS_FIELDS, KNOWN_DELEGATION_FIELDS,
};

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

type DecodedV2 = (Vec<ListEntry>, Vec<ListEntry>, Vec<IncompatibleEntry>);

pub(crate) fn quarantine_app_by_id(
    app_id: &str,
    reason: String,
    apps: &mut Vec<ListEntry>,
    releases: &mut Vec<ListEntry>,
    tarballs: &mut BTreeMap<String, RegistryTarballMeta>,
    incompatible: &mut Vec<IncompatibleEntry>,
) {
    let mut in_apps = false;
    let mut first_ver = None;
    apps.retain(|e| {
        if e.app_id == app_id {
            in_apps = true;
            if first_ver.is_none() {
                first_ver = Some(e.app_version.clone());
            }
            false
        } else {
            true
        }
    });
    releases.retain(|e| {
        if e.app_id == app_id {
            if first_ver.is_none() {
                first_ver = Some(e.app_version.clone());
            }
            false
        } else {
            true
        }
    });
    let prefix = format!("{app_id}@");
    tarballs.retain(|k, _| !k.starts_with(&prefix));
    record_incompatible(
        incompatible,
        IncompatibleEntry {
            app_id: app_id.to_owned(),
            app_version: first_ver,
            in_apps: in_apps
                || incompatible
                    .iter()
                    .any(|old| old.app_id == app_id && old.in_apps),
            reason,
        },
    );
}

pub(crate) fn decode_v2_entries(
    raw_apps: &[Value],
    raw_releases: &[Value],
    channel: &str,
    api_version: u32,
    validate_fields: impl Fn(&ListEntry) -> Result<(), String>,
    verify: impl Fn(&ListEntry) -> Result<(), String>,
) -> Result<DecodedV2, String> {
    let mut seen_apps = HashSet::new();
    let mut apps = Vec::with_capacity(raw_apps.len());
    let mut incompatible = Vec::new();
    for value in raw_apps {
        match inspect_v2_entry(value, channel, api_version, true, &validate_fields, &verify)? {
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
        match inspect_v2_entry(
            value,
            channel,
            api_version,
            false,
            &validate_fields,
            &verify,
        )? {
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

fn is_non_security_metadata_field(name: &str) -> bool {
    !name.contains('.') && name.starts_with("display_")
}

fn parse_entry_header(
    obj: &Map<String, Value>,
    channel: &str,
    api_version: u32,
    in_apps: bool,
) -> Result<(String, Option<String>), String> {
    let invalid = || "registry list has an invalid app entry".to_owned();
    let app_id = obj
        .get("app_id")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let entry_channel = obj
        .get("channel")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let entry_api = obj
        .get("api_version")
        .and_then(Value::as_u64)
        .ok_or_else(invalid)?;
    let status = obj
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    if !valid_app_id(app_id)
        || entry_channel != channel
        || entry_api != u64::from(api_version)
        || status != "listed"
    {
        return Err(invalid());
    }
    let app_version = match obj.get("app_version") {
        Some(Value::String(v)) if crate::valid_app_version(v) => Some(v.clone()),
        None if in_apps => None,
        _ => return Err(invalid()),
    };
    Ok((app_id.to_owned(), app_version))
}

fn inspect_v2_entry(
    raw_entry: &Value,
    channel: &str,
    api_version: u32,
    in_apps: bool,
    validate_fields: impl FnOnce(&ListEntry) -> Result<(), String>,
    verify: impl FnOnce(&ListEntry) -> Result<(), String>,
) -> Result<EntryOutcome, String> {
    let Some(obj) = raw_entry.as_object() else {
        return Err("registry list has an invalid app entry".into());
    };
    let (app_id, app_version) = parse_entry_header(obj, channel, api_version, in_apps)?;
    let unknown_fields = unknown_field_names(obj);
    let semantic_unknown: Vec<&str> = unknown_fields
        .iter()
        .map(String::as_str)
        .filter(|name| !is_non_security_metadata_field(name))
        .collect();
    let has_semantic_unknown = !semantic_unknown.is_empty();

    match serde_json::from_value::<ListEntry>(raw_entry.clone()) {
        Ok(entry) => {
            validate_fields(&entry)?;
            match verify(&entry) {
                Ok(()) if !has_semantic_unknown => Ok(EntryOutcome::Verified(Box::new(entry))),
                Ok(()) => Ok(EntryOutcome::Incompatible(IncompatibleEntry {
                    app_id,
                    app_version: Some(entry.app_version),
                    in_apps,
                    reason: format!(
                        "entry carries unrecognized field(s) ({}) that this build cannot enforce",
                        semantic_unknown.join(", ")
                    ),
                })),
                Err(err) if has_semantic_unknown => {
                    Ok(EntryOutcome::Incompatible(IncompatibleEntry {
                        app_id,
                        app_version: Some(entry.app_version),
                        in_apps,
                        reason: format!(
                            "entry carries unknown field(s) ({}) and could not be verified by this build: {err}",
                            semantic_unknown.join(", ")
                        ),
                    }))
                }
                Err(err) => Err(err),
            }
        }
        Err(de_err)
            if has_semantic_unknown
                && core_known_fields_present_and_typed(obj)
                && optional_fields_allow_quarantine(obj) =>
        {
            Ok(EntryOutcome::Incompatible(IncompatibleEntry {
                app_id,
                app_version,
                in_apps,
                reason: format!(
                    "entry carries unknown field(s) ({}) that this build cannot parse: {de_err}",
                    semantic_unknown.join(", ")
                ),
            }))
        }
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
