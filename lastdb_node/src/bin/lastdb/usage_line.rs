//! The cloud usage, upgrade and version lines of `lastdb status`, from `cloud_sync.databases.<id>` of `/api/status`.

use lastdb_api::StatusCloudSync;

use super::snapshot_line::size;

/// One line for each database this device put something in. The numbers are what this device put and
/// the relay accepted, less what the trims and the sweeps it asked for released. They are not what the
/// account is billed: the entries and files of another device of the owner are not in them, and a
/// sweep also releases files that another device put.
fn push_usage_lines(sync: &StatusCloudSync, out: &mut Vec<String>) {
    out.extend(sync.databases.iter().filter_map(|(id, database)| {
        let usage = database.usage.as_ref()?;
        let held = usage
            .entry_bytes
            .saturating_add(usage.blob_bytes)
            .saturating_sub(usage.released_bytes.saturating_add(usage.released_blob_bytes));
        let unconfirmed = usage.unconfirmed_blobs;
        let cut_off = if unconfirmed == 0 {
            String::new()
        } else {
            let unconfirmed_size = size(usage.unconfirmed_blob_bytes);
            format!("; {unconfirmed} files ({unconfirmed_size}) were cut off before their upload ended and are not counted")
        };
        let label = id.get(..8).unwrap_or(id);
        let put = format!(
            "put {} entries ({}) and {} files ({}); trims released {} entries ({}); sweeps released {} files ({})",
            usage.entries,
            size(usage.entry_bytes),
            usage.blobs,
            size(usage.blob_bytes),
            usage.released_entries,
            size(usage.released_bytes),
            usage.released_blobs,
            size(usage.released_blob_bytes),
        );
        if usage.complete {
            let held_size = size(held);
            return Some(format!(
                "Cloud usage {label}: this device {put}; {held_size} on the relay from this device (other devices are not counted){cut_off}"
            ));
        }
        let since = i64::try_from(usage.since_ms)
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map_or_else(
                || "an unknown time".to_owned(),
                |when| when.format("%Y-%m-%d %H:%MZ").to_string(),
            );
        Some(format!(
            "Cloud usage {label} since {since} (this device uploaded before the account began; earlier uploads are not counted): {put}{cut_off}"
        ))
    }));
}

/// Report a blocked entry and any distinct turn error, including a refusal before the first write.
fn blocked_upload_lines(sync: &StatusCloudSync) -> Vec<String> {
    let mut lines = Vec::new();
    for (id, database) in &sync.databases {
        let label = id.get(..8).unwrap_or(id);
        let blocked = database.upload.oldest_blocked.as_ref();
        let reason = blocked.map(|blocked| blocked.reason.as_str());
        if let Some(blocked) = blocked {
            lines.push(format!(
                "Cloud upload blocked ({label}, entry {}): {}",
                blocked.writer_seq, blocked.reason
            ));
        }
        if let Some(error) = database
            .last_turn_error
            .as_deref()
            .filter(|error| Some(*error) != reason)
        {
            lines.push(format!("Cloud sync ({label}): {error}"));
        }
        if let Some(needs) = &database.needs_upgrade {
            let scope = if needs.database_paused {
                "the database is paused. Reads continue; writes are refused until LastDB is upgraded."
            } else {
                "one member stream waits. Local reads and writes continue."
            };
            // The daemon says its own version in the same row; the CLI is the same build.
            let this = database
                .versions
                .as_ref()
                .map_or_else(|| mutation_log::THIS_BUILD.to_string(), |seen| seen.this.clone());
            let why = needs.needs.as_ref().map_or_else(
                || {
                    format!(
                        "this LastDB does not understand `{}` (entry {})",
                        needs.unknown, needs.seq
                    )
                },
                |newer| {
                    format!(
                        "`{}` (entry {}) needs LastDB {newer} or newer; this is {this}",
                        needs.unknown, needs.seq
                    )
                },
            );
            lines.push(format!(
                "Upgrade LastDB ({label}): needs_upgrade, {why}; {scope}"
            ));
        }
    }
    lines
}

/// The LastDB versions in each database: this node's own, and for every stream it read, the
/// LastDB that signed the newest entry and the newest LastDB that an entry needs. A stream is
/// named by the first characters of its signer key and of its stream id.
fn version_lines(sync: &StatusCloudSync) -> Vec<String> {
    let mut lines = Vec::new();
    for (id, database) in &sync.databases {
        let Some(versions) = database.versions.as_ref() else {
            continue;
        };
        let label = id.get(..8).unwrap_or(id);
        lines.push(format!(
            "LastDB versions ({label}): this LastDB is {}; {} streams read",
            versions.this,
            versions.streams.len()
        ));
        for stream in &versions.streams {
            let (signer, device) = stream
                .stream
                .split_once(':')
                .unwrap_or((stream.stream.as_str(), ""));
            lines.push(format!(
                "  stream {}:{} written by LastDB {}, needs LastDB {} or newer",
                signer.get(..8).unwrap_or(signer),
                device.get(..8).unwrap_or(device),
                stream.written_by,
                stream.needs
            ));
        }
    }
    lines
}

/// Blocked upload, version and usage lines of `lastdb status`.
pub(crate) fn status_tail_lines(sync: &StatusCloudSync) -> Vec<String> {
    let mut lines = blocked_upload_lines(sync);
    lines.extend(version_lines(sync));
    push_usage_lines(sync, &mut lines);
    lines
}
