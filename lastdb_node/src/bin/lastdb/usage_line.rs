//! The blocked-upload, upgrade, and protocol-level lines of `lastdb status`, from `cloud_sync.databases.<id>` of `/api/v2/status`.

use lastdb_api::StatusCloudSync;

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
                blocked.seq, blocked.reason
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
            // The daemon says its own level in the same row; the CLI is the same build.
            let this = database.versions.as_ref().map_or_else(
                || mutation_log::THIS_LEVEL.to_string(),
                |seen| seen.this.clone(),
            );
            let why = needs.needs.as_ref().map_or_else(
                || {
                    format!(
                        "this LastDB does not understand `{}` (entry {})",
                        needs.unknown, needs.seq
                    )
                },
                |newer| {
                    format!(
                        "`{}` (entry {}) needs protocol level {newer}; this LastDB reads up to level {this}",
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

/// The protocol levels in each database: the highest this node reads, and for every stream it
/// read, the highest level an entry needs. A stream is named by the first characters of its
/// signer key and of its stream id.
fn version_lines(sync: &StatusCloudSync) -> Vec<String> {
    let mut lines = Vec::new();
    for (id, database) in &sync.databases {
        let Some(versions) = database.versions.as_ref() else {
            continue;
        };
        let label = id.get(..8).unwrap_or(id);
        lines.push(format!(
            "Protocol levels ({label}): this LastDB reads up to level {}; {} streams read",
            versions.this,
            versions.streams.len()
        ));
        for stream in &versions.streams {
            let (signer, device) = stream
                .stream
                .split_once(':')
                .unwrap_or((stream.stream.as_str(), ""));
            lines.push(format!(
                "  stream {}:{} needs level {}",
                signer.get(..8).unwrap_or(signer),
                device.get(..8).unwrap_or(device),
                stream.needs
            ));
        }
    }
    lines
}

/// Blocked upload and protocol-level lines of `lastdb status`.
pub(crate) fn status_tail_lines(sync: &StatusCloudSync) -> Vec<String> {
    let mut lines = blocked_upload_lines(sync);
    lines.extend(version_lines(sync));
    lines
}
