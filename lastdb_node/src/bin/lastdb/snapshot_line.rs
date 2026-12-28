//! The snapshot lines of `lastdb status`, from `cloud_sync.snapshot` of `/api/v2/status`, and the
//! cloud storage line, from `cloud_sync.sweep`.

use lastdb_api::{StatusCloudSync, StatusSnapshot, StatusSnapshotState};

/// The lines that name the newest snapshot of the personal database. A node that syncs through a
/// relay address in its environment has no saved cloud connection, so the line does not wait for one.
pub(crate) fn snapshot_lines(sync: &StatusCloudSync) -> Vec<String> {
    let snapshot = &sync.snapshot;
    let state = snapshot.state;
    let mut lines = vec![match facts(snapshot) {
        Some(facts) => format!("Snapshot: {facts}"),
        None if state == StatusSnapshotState::InProgress => {
            "Snapshot: none yet, the first snapshot of this home is in progress".to_owned()
        }
        None if state == StatusSnapshotState::Published => partial_summary("published", snapshot),
        None if state == StatusSnapshotState::Installed => partial_summary("installed", snapshot),
        None => "Snapshot: none yet".to_owned(),
    }];
    match state {
        StatusSnapshotState::InProgress => {
            if let Some(message) = &snapshot.message {
                lines.push(format!("Snapshot uploading: {message}"));
            }
        }
        StatusSnapshotState::Blocked => {
            let message = snapshot
                .message
                .as_deref()
                .unwrap_or("the relay refused it");
            lines.push(format!("Snapshot blocked: {message}"));
        }
        _ => {}
    }
    lines
}

/// The line that says what the relay held after the last sweep of this node, beside the size of
/// the snapshot the sweep kept. A sweep drops every stored file that the newest snapshot and the
/// entries after it do not name. No line before the first sweep. A second line says why a sweep
/// that is due waits, when the relay refused its drops.
pub(crate) fn storage_lines(sync: &StatusCloudSync) -> Vec<String> {
    let sweep = &sync.sweep;
    let mut lines = Vec::new();
    if let (Some(files), Some(bytes), Some(snapshot_files), Some(snapshot_bytes)) = (
        sweep.cloud_files,
        sweep.cloud_bytes,
        sweep.snapshot_files,
        sweep.snapshot_bytes,
    ) {
        lines.push(format!(
            "Cloud storage: {files} files, {} on the relay after the last sweep (the snapshot it kept: {snapshot_files} files, {})",
            size(bytes),
            size(snapshot_bytes),
        ));
    }
    if let Some(message) = &sweep.message {
        lines.push(format!("Cloud storage sweep waits: {message}"));
    }
    lines
}

/// When it was taken, how many files and bytes, where it is, and how far it covers this device.
fn facts(snapshot: &StatusSnapshot) -> Option<String> {
    let taken_at_ms = i64::try_from(snapshot.taken_at_ms?).ok()?;
    let when = chrono::DateTime::from_timestamp_millis(taken_at_ms)?
        .with_timezone(&chrono::Local)
        .format("%Y-%m-%d %H:%M:%S %z");
    Some(format!(
        "{when}, {} files, {}, on {}, covers this device through entry {}",
        snapshot.files?,
        size(snapshot.bytes?),
        snapshot.relay.as_deref()?,
        snapshot.last_seq?,
    ))
}

/// Fallback line when a snapshot is published or installed without full local metadata.
fn partial_summary(label: &str, snapshot: &StatusSnapshot) -> String {
    let mut parts = Vec::new();
    if let Some(taken_at_ms) = snapshot
        .taken_at_ms
        .and_then(|ms| i64::try_from(ms).ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
    {
        parts.push(
            taken_at_ms
                .with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M:%S %z")
                .to_string(),
        );
    }
    if let Some(files) = snapshot.files {
        parts.push(format!("{files} files"));
    }
    if let Some(bytes) = snapshot.bytes {
        parts.push(size(bytes));
    }
    if let Some(relay) = snapshot.relay.as_deref() {
        parts.push(format!("on {relay}"));
    }
    if let Some(last_seq) = snapshot.last_seq {
        parts.push(format!("covers this device through entry {last_seq}"));
    } else if let Some(seq) = snapshot.seq {
        parts.push(format!("revision {seq}"));
    }
    if parts.is_empty() {
        format!("Snapshot: {label} (metadata pending)")
    } else {
        format!("Snapshot: {label}, {}", parts.join(", "))
    }
}

/// A length with one decimal in the largest binary unit that fits.
pub(crate) fn size(bytes: u64) -> String {
    for (name, unit) in [("GiB", 1u64 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)] {
        if bytes >= unit {
            let tenths = u128::from(bytes) * 10 / u128::from(unit);
            return format!("{}.{} {name}", tenths / 10, tenths % 10);
        }
    }
    format!("{bytes} B")
}
