//! Check stored signed entries for the personal database proof. It changes nothing.
//!
//! An entry is the frame its writer signed. This tool reads frames with the product's own reader
//! (`mutation_log::SignedEntry`), which takes only a frame whose signature verifies and whose
//! fields are exactly those of its kind, and says in JSON what each entry is, so a script needs
//! no reader of frames of its own.
//!
//! - `entry_audit disk DATA_DIR` reads every stream under `DATA_DIR/logs/<database>/<node>/<device>/`
//!   and reports, for each, the floor (`floor.json`), the first and last stored seq, the count, the
//!   hash of the last entry, the kinds found and every problem found: a row that is no stored row
//!   (a frame that does not verify is none), a seq that is not the one in the file name, a gap, a
//!   first entry that does not follow the floor, or a `prev_hash` that is not the hash of the
//!   entry before it. It also lists the file digests that stored data entries name and the
//!   manifests that stored `snapshot` entries name, and every stored entry this build does not
//!   understand (`not_understood`): one of a label it does not know, or one of a known label
//!   that needs a newer LastDB (`known_label`, `needs`), with the label as the frame reader gives it. A segment item (a row keyed at its last seq
//!   that names a blob under `DATA_DIR/blobs/`) is read as the entries its blob holds, and its
//!   blob counts as a named file.
//! - `entry_audit chain` reads `{"floor": null | {"seq", "hash"}, "entries": [...]}` on stdin
//!   (entries as `log/read` returned them, from the first one after the floor) and reports the
//!   same for them, with the hash of every entry and what every entry is (`entries`). A read has
//!   no floor hash on a relay that does not show it, so the first entry is then not linked to the
//!   one before it.

use std::collections::BTreeSet;
use std::io::Read;
use std::path::{Path, PathBuf};

use mutation_log::{EntryKind, SignedEntry};
use relay_protocol::{StoredItem, StoredRow, StoredSegment};
use serde_json::{json, Value};

const ZERO_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// The stored entries of one stream, ascending by the seq each was stored or sent at, and what
/// is known of its floor.
struct Stream {
    entries: Vec<(u64, SignedEntry)>,
    floor: Option<(u64, String)>,
    /// True when the first entry must be the one after the floor (or seq 1 with no floor).
    strict_start: bool,
    /// Problems found before the chain was checked.
    problems: Vec<String>,
}

const fn kind_name(entry: &SignedEntry) -> &'static str {
    match entry.kind() {
        EntryKind::Birth => "birth",
        EntryKind::Data => "data",
        EntryKind::Grant => "grant",
        EntryKind::Heads => "heads",
        EntryKind::Snapshot => "snapshot",
        EntryKind::NotUnderstood => "not_understood",
    }
}

/// What `entry` is, for a script: its place, its hash, its kind, the file a data entry names
/// and the manifest a snapshot entry names.
fn describe(entry: &SignedEntry) -> Value {
    let header = entry.header();
    let mut said = json!({
        "node_key": header.node_key.to_hex(),
        "device_id": header.device_id.to_hex(),
        "writer_seq": header.writer_seq,
        "hash": entry.id().to_hex(),
        "kind": kind_name(entry),
        "frame_bytes": entry.frame().len(),
        "needs": header.needs.to_string(),
        "written_by": header.written_by.to_string(),
    });
    match entry {
        SignedEntry::Data { body, .. } => {
            if let Some(file) = &body.file {
                said["file_sha256"] = json!(file.to_hex());
            }
        }
        SignedEntry::Snapshot { body, .. } => {
            said["manifest_sha256"] = json!(body.manifest_sha256.to_hex());
            said["manifest_bytes"] = json!(body.manifest_bytes);
        }
        _ => {}
    }
    said
}

fn check(stream: Stream) -> Value {
    let mut problems = stream.problems;
    let mut hashes: Vec<Value> = Vec::new();
    let mut described: Vec<Value> = Vec::new();
    let mut previous = stream.floor.clone();
    let mut kinds: BTreeSet<&'static str> = BTreeSet::new();
    if stream.strict_start {
        let expected = stream.floor.as_ref().map_or(1, |(seq, _)| seq + 1);
        if let Some((first, _)) = stream
            .entries
            .first()
            .filter(|(first, _)| *first != expected)
        {
            problems.push(format!("the first entry is {first}, expected {expected}"));
        }
    }
    for (seq, entry) in &stream.entries {
        let header = entry.header();
        kinds.insert(kind_name(entry));
        if header.writer_seq != *seq {
            problems.push(format!("entry {seq} says it is {}", header.writer_seq));
        }
        let hash = entry.id().to_hex();
        let names = header.prev_hash.to_hex();
        if let Some((before, before_hash)) = &previous {
            if before + 1 == *seq && names != *before_hash {
                problems.push(format!(
                    "entry {seq} names {names} as its previous entry, which hashes to {before_hash}"
                ));
            }
            if before + 1 != *seq {
                problems.push(format!("a gap: entry {seq} follows entry {before}"));
            }
        } else if *seq == 1 && names != ZERO_HASH {
            problems.push("entry 1 names a previous entry".to_owned());
        }
        hashes.push(json!({ "seq": seq, "hash": hash }));
        described.push(describe(entry));
        previous = Some((*seq, hash));
    }
    json!({
        "floor": stream.floor.as_ref().map_or(0, |(seq, _)| *seq),
        "first": stream.entries.first().map_or(0, |(seq, _)| *seq),
        "last": stream.entries.last().map_or(0, |(seq, _)| *seq),
        "count": stream.entries.len(),
        "last_hash": hashes.last().map_or(Value::Null, |item| item["hash"].clone()),
        "kinds": kinds,
        "hashes": hashes,
        "entries": described,
        "problems": problems,
    })
}

fn read_json(path: &Path) -> Result<Value, String> {
    let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))
}

fn subdirs(path: &Path) -> Vec<(String, PathBuf)> {
    let Ok(listed) = std::fs::read_dir(path) else {
        return Vec::new();
    };
    let mut found: Vec<(String, PathBuf)> = listed
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.path(),
            )
        })
        .collect();
    found.sort();
    found
}

/// The rows of one stream directory, read: its entries, the count of its segment items, the
/// blobs those name, and every row that could not be read.
struct Rows {
    entries: Vec<(u64, SignedEntry)>,
    segments: u64,
    segment_blobs: Vec<String>,
    problems: Vec<String>,
}

fn read_rows(data_dir: &Path, device_dir: &Path) -> Result<Rows, String> {
    let mut rows = Rows {
        entries: Vec::new(),
        segments: 0,
        segment_blobs: Vec::new(),
        problems: Vec::new(),
    };
    for file in std::fs::read_dir(device_dir)
        .map_err(|error| error.to_string())?
        .flatten()
    {
        let name = file.file_name().to_string_lossy().into_owned();
        let Some(seq) = name
            .strip_suffix(".json")
            .and_then(|stem| stem.parse::<u64>().ok())
        else {
            continue;
        };
        let bytes = std::fs::read(file.path())
            .map_err(|error| format!("{}: {error}", file.path().display()))?;
        match StoredRow::read_stored(&bytes) {
            Ok(StoredItem::Entry(entry)) => rows.entries.push((seq, *entry)),
            Ok(StoredItem::Segment(segment)) => {
                rows.segments += 1;
                match expand_segment(data_dir, seq, &segment) {
                    Ok(held) => {
                        rows.segment_blobs.push(segment.sha256);
                        rows.entries.extend(held);
                    }
                    Err(problem) => rows.problems.push(problem),
                }
            }
            Err(problem) => rows.problems.push(format!("row {seq}: {problem}")),
        }
    }
    rows.entries.sort_by_key(|(seq, _)| *seq);
    Ok(rows)
}

fn read_floor(device_dir: &Path) -> Result<Option<(u64, String)>, String> {
    let floor_path = device_dir.join("floor.json");
    if !floor_path.is_file() {
        return Ok(None);
    }
    let value = read_json(&floor_path)?;
    let seq = value["seq"].as_u64().ok_or("floor.json has no seq")?;
    let hash = value["hash"].as_str().ok_or("floor.json has no hash")?;
    Ok(Some((seq, hash.to_owned())))
}

fn disk(data_dir: &Path) -> Result<Value, String> {
    let mut streams = Vec::new();
    let mut files: BTreeSet<String> = BTreeSet::new();
    let mut snapshots = Vec::new();
    let mut not_understood = Vec::new();
    for (database, database_dir) in subdirs(&data_dir.join("logs")) {
        for (node, node_dir) in subdirs(&database_dir) {
            for (device, device_dir) in subdirs(&node_dir) {
                let rows = read_rows(data_dir, &device_dir)?;
                files.extend(rows.segment_blobs);
                for (seq, entry) in &rows.entries {
                    match entry {
                        SignedEntry::Data { body, .. } => {
                            files.extend(body.file.as_ref().map(mutation_log::Hex32::to_hex));
                        }
                        SignedEntry::Snapshot { body, .. } => snapshots.push(json!({
                            "device_id": device,
                            "seq": seq,
                            "manifest_sha256": body.manifest_sha256.to_hex(),
                            "manifest_bytes": body.manifest_bytes,
                        })),
                        SignedEntry::NotUnderstood { label, .. } => not_understood.push(json!({
                            "database_id": database,
                            "node_key": node,
                            "device_id": device,
                            "seq": seq,
                            "label": label,
                            "hash": entry.id().to_hex(),
                            "frame_bytes": entry.frame().len(),
                            // True for a label this build knows: the entry is not understood
                            // only because it needs a newer LastDB than this build.
                            "known_label": mutation_log::LogLabel::parse(label).is_some(),
                            "needs": entry.header().needs.to_string(),
                            "written_by": entry.header().written_by.to_string(),
                        })),
                        _ => {}
                    }
                }
                let mut report = check(Stream {
                    entries: rows.entries,
                    floor: read_floor(&device_dir)?,
                    strict_start: true,
                    problems: rows.problems,
                });
                // Neither the hash nor the description of every entry of a large stream is
                // needed here.
                report["hashes"] = Value::Null;
                report["entries"] = Value::Null;
                report["segments"] = json!(rows.segments);
                report["database_id"] = json!(database);
                report["node_key"] = json!(node);
                report["device_id"] = json!(device);
                streams.push(report);
            }
        }
    }
    Ok(json!({
        "streams": streams,
        "named_files": files,
        "snapshots": snapshots,
        "not_understood": not_understood,
    }))
}

/// The entries a segment item stored at `key` holds, read from its blob under `DATA_DIR/blobs/`.
/// The item must be stored at its last seq, and the blob must hold exactly `first_seq..=last_seq`
/// with the last entry hashing to `last_hash`. A problem names the item.
fn expand_segment(
    data_dir: &Path,
    key: u64,
    segment: &StoredSegment,
) -> Result<Vec<(u64, SignedEntry)>, String> {
    let (first, last) = (segment.first_seq, segment.last_seq);
    if last != key || first == 0 || first > last {
        return Err(format!("the segment item at {key} covers {first}..={last}"));
    }
    let sha256 = &segment.sha256;
    let bytes = std::fs::read(data_dir.join("blobs").join(sha256))
        .map_err(|error| format!("the segment blob {sha256} of item {key}: {error}"))?;
    let seg_ref = relay_protocol::SegmentRef {
        node_key: segment.node_key.clone(),
        device_id: segment.device_id.clone(),
        first_seq: first,
        last_seq: last,
        last_hash: segment.last_hash.clone(),
        sha256: sha256.clone(),
        bytes: segment.bytes,
        url: String::new(),
        headers: std::collections::BTreeMap::new(),
        expires_at_ms: 0,
    };
    let entries = relay_protocol::decode_segment(&seg_ref, &bytes)?;
    Ok(entries
        .into_iter()
        .map(|entry| (entry.header().writer_seq, entry))
        .collect())
}

fn floor_of(value: &Value) -> Result<Option<(u64, String)>, String> {
    let Some(floor) = value.get("floor").filter(|floor| floor.is_object()) else {
        return Ok(None);
    };
    let seq = floor["seq"].as_u64().ok_or("the floor has no seq")?;
    let hash = floor["hash"].as_str().ok_or("the floor has no hash")?;
    Ok(Some((seq, hash.to_owned())))
}

fn chain() -> Result<Value, String> {
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .map_err(|error| error.to_string())?;
    let value: Value = serde_json::from_str(&input).map_err(|error| error.to_string())?;
    let floor = floor_of(&value)?;
    let mut entries = Vec::new();
    for (index, item) in value["entries"]
        .as_array()
        .ok_or("no entries")?
        .iter()
        .enumerate()
    {
        if item.get("segment").is_some() {
            return Err("chain takes entries; expand a segment item before the check".into());
        }
        let text = item
            .as_str()
            .ok_or_else(|| format!("item {index} is not the text of a signed entry"))?;
        let entry = SignedEntry::from_text(text)
            .map_err(|error| format!("item {index} is no signed entry: {error}"))?;
        entries.push((entry.header().writer_seq, entry));
    }
    Ok(check(Stream {
        entries,
        floor,
        strict_start: false,
        problems: Vec::new(),
    }))
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let result = match (args.get(1).map(String::as_str), args.get(2)) {
        (Some("disk"), Some(dir)) => disk(Path::new(dir)),
        (Some("chain"), None) => chain(),
        _ => {
            eprintln!("usage: entry_audit disk DATA_DIR | entry_audit chain < entries.json");
            std::process::exit(2);
        }
    };
    match result {
        Ok(report) => println!("{report}"),
        Err(error) => {
            eprintln!("entry_audit: {error}");
            std::process::exit(1);
        }
    }
}
