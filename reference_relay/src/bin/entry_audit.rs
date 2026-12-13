//! Check stored signed entries for the personal database proof. It changes nothing.
//!
//! - `entry_audit disk DATA_DIR` reads every stream under `DATA_DIR/logs/<database>/<node>/<device>/`
//!   and reports, for each, the floor (`floor.json`), the first and last stored seq, the count, the
//!   hash of the last entry and every problem found: a seq that is not the one in the file name, a
//!   bad signature (every entry of a stream up to 200 entries, a sample of a longer one), a gap, a first entry that does not follow the floor, or a `prev_hash` that is not
//!   the hash of the entry before it. It also lists the file digests that stored data entries name
//!   and the manifests that stored `snapshot` entries name. A segment item (a file keyed at its
//!   last seq that names a blob under `DATA_DIR/blobs/`) is read as the entries its blob holds,
//!   and its blob counts as a named file.
//! - `entry_audit chain` reads `{"floor": null | {"seq", "hash"}, "entries": [...]}` on stdin (entries
//!   as `log/read` returned them, from the first one after the floor) and reports the same for them,
//!   with the hash of every entry. A read has no floor hash on a relay that does not show it, so the
//!   first entry is then not linked to the one before it.
//! - `entry_audit closed PATH...` reads exported entries and reports every one that is not in
//!   the closed form of its kind (`mutation_log::read_closed_entry`). A PATH is a file or a
//!   directory (read to a depth of 8). A file holds one entry, a JSON list of entries, a
//!   `log/read` answer, or one entry on each line (the bytes of a log segment). It exits 1
//!   when an entry is not closed, is of a kind this build does not know, or is no entry.
//!
//! `disk` and `chain` also report an entry that is not in its closed form as a problem.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::Path;

use mutation_log::{entry_hash, read_closed_entry, read_entry, verify_entry_signature};
use serde_json::{json, Value};

const ZERO_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// The stored entries of one stream, ascending by seq, and what is known of its floor.
struct Stream {
    entries: Vec<(u64, Value)>,
    floor: Option<(u64, String)>,
    /// True when the first entry must be the one after the floor (or seq 1 with no floor).
    strict_start: bool,
    /// Verify the signature of every entry with this index step, and of the last entry. The hash
    /// chain covers every signature (an entry hash includes it), and the relay and the nodes verified
    /// each one when they took it, so a long stream is sampled to keep a debug build fast.
    verify_every: usize,
}

fn check(stream: &Stream) -> Value {
    let mut problems: Vec<String> = Vec::new();
    let mut hashes: Vec<Value> = Vec::new();
    let mut previous = stream.floor.clone();
    let mut kinds: BTreeSet<String> = BTreeSet::new();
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
    for (index, (seq, value)) in stream.entries.iter().enumerate() {
        let read = read_closed_entry(value).or_else(|error| {
            problems.push(format!("entry {seq}: {error}"));
            read_entry(value.clone())
        });
        let Ok(signed) = read else {
            previous = None;
            continue;
        };
        let header = signed.header();
        kinds.insert(value["kind"].as_str().unwrap_or("?").to_owned());
        if header.writer_seq != *seq {
            problems.push(format!("entry {seq} says it is {}", header.writer_seq));
        }
        let sampled = index % stream.verify_every == 0 || index + 1 == stream.entries.len();
        if sampled && verify_entry_signature(&signed).is_err() {
            problems.push(format!("entry {seq} has a bad signature"));
        }
        let Ok(hash) = entry_hash(&signed) else {
            problems.push(format!("entry {seq} cannot be hashed"));
            previous = None;
            continue;
        };
        let hash = hash.to_hex();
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
        "problems": problems,
    })
}

fn read_json(path: &Path) -> Result<Value, String> {
    let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))
}

fn subdirs(path: &Path) -> Vec<(String, std::path::PathBuf)> {
    let Ok(listed) = std::fs::read_dir(path) else {
        return Vec::new();
    };
    let mut found: Vec<(String, std::path::PathBuf)> = listed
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

fn disk(data_dir: &Path) -> Result<Value, String> {
    let mut streams = Vec::new();
    let mut files: BTreeSet<String> = BTreeSet::new();
    let mut snapshots = Vec::new();
    for (database, database_dir) in subdirs(&data_dir.join("logs")) {
        for (node, node_dir) in subdirs(&database_dir) {
            for (device, device_dir) in subdirs(&node_dir) {
                let mut entries: Vec<(u64, Value)> = Vec::new();
                let mut segment_problems: Vec<String> = Vec::new();
                let mut segment_count = 0u64;
                for file in std::fs::read_dir(&device_dir)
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
                    let value = read_json(&file.path())?;
                    if value.get("segment").is_some() {
                        segment_count += 1;
                        match expand_segment(data_dir, seq, &value["segment"]) {
                            Ok(held) => {
                                if let Some(digest) = value["segment"]["sha256"].as_str() {
                                    files.insert(digest.to_owned());
                                }
                                entries.extend(held);
                            }
                            Err(problem) => segment_problems.push(problem),
                        }
                        continue;
                    }
                    entries.push((seq, value));
                }
                entries.sort_by_key(|(seq, _)| *seq);
                let floor_path = device_dir.join("floor.json");
                let floor = if floor_path.is_file() {
                    let value = read_json(&floor_path)?;
                    let seq = value["seq"].as_u64().ok_or("floor.json has no seq")?;
                    let hash = value["hash"].as_str().ok_or("floor.json has no hash")?;
                    Some((seq, hash.to_owned()))
                } else {
                    None
                };
                for (seq, value) in &entries {
                    if let Some(digest) = value["file"]["sha256"].as_str() {
                        files.insert(digest.to_owned());
                    }
                    if value["kind"] == "snapshot" {
                        snapshots.push(json!({
                            "device_id": device,
                            "seq": seq,
                            "manifest_sha256": value["manifest_sha256"],
                            "manifest_bytes": value["manifest_bytes"],
                        }));
                    }
                }
                let verify_every = (entries.len() / 200).max(1);
                let mut report = check(&Stream {
                    entries,
                    floor,
                    strict_start: true,
                    verify_every,
                });
                // The hash of every entry of a large stream is not needed here.
                report["hashes"] = Value::Null;
                if let Some(problems) = report["problems"].as_array_mut() {
                    problems.extend(segment_problems.into_iter().map(Value::from));
                }
                report["segments"] = json!(segment_count);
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
    }))
}

/// The entries a segment item stored at `key` holds, read from its blob under `DATA_DIR/blobs/`.
/// The item must be stored at its last seq, and the blob must hold exactly `first_seq..=last_seq`
/// with the last entry hashing to `last_hash`. A problem names the item.
fn expand_segment(data_dir: &Path, key: u64, segment: &Value) -> Result<Vec<(u64, Value)>, String> {
    let (
        Some(node_key),
        Some(device_id),
        Some(first),
        Some(last),
        Some(sha256),
        Some(last_hash),
        Some(byte_len),
    ) = (
        segment["node_key"].as_str(),
        segment["device_id"].as_str(),
        segment["first_seq"].as_u64(),
        segment["last_seq"].as_u64(),
        segment["sha256"].as_str(),
        segment["last_hash"].as_str(),
        segment["bytes"].as_u64(),
    )
    else {
        return Err(format!("the segment item at {key} lacks a field"));
    };
    if last != key || first == 0 || first > last {
        return Err(format!("the segment item at {key} covers {first}..={last}"));
    }
    let bytes = std::fs::read(data_dir.join("blobs").join(sha256))
        .map_err(|error| format!("the segment blob {sha256} of item {key}: {error}"))?;
    let seg_ref = relay_protocol::SegmentRef {
        node_key: node_key.to_owned(),
        device_id: device_id.to_owned(),
        first_seq: first,
        last_seq: last,
        last_hash: last_hash.to_owned(),
        sha256: sha256.to_owned(),
        bytes: byte_len,
        url: String::new(),
        headers: std::collections::BTreeMap::new(),
        expires_at_ms: 0,
    };
    let entries = relay_protocol::decode_segment(&seg_ref, &bytes)?;
    // The lines as stored, so the check sees the bytes the node wrote and not a second encoding.
    let lines: Vec<Value> = bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(serde_json::from_slice)
        .collect::<Result<_, _>>()
        .map_err(|error| format!("segment {key}: {error}"))?;
    if lines.len() != entries.len() {
        return Err(format!(
            "segment {key} holds {} lines and {} entries",
            lines.len(),
            entries.len()
        ));
    }
    Ok(entries
        .iter()
        .map(|entry| entry.header().writer_seq)
        .zip(lines)
        .collect())
}

/// What `closed` found.
#[derive(Default)]
struct Closed {
    files: u64,
    entries: u64,
    segment_items: u64,
    kinds: BTreeMap<String, u64>,
    problems: Vec<String>,
}

impl Closed {
    fn entry(&mut self, place: &str, value: &Value) {
        if value.get("segment").is_some() && value.get("kind").is_none() {
            // A `log/read` item that names a segment: its entries are in the segment's blob.
            self.segment_items += 1;
            return;
        }
        self.entries += 1;
        match read_closed_entry(value) {
            Ok(entry) => {
                *self
                    .kinds
                    .entry(entry.kind().wire().to_owned())
                    .or_default() += 1;
            }
            Err(error) => self.problems.push(format!("{place}: {error}")),
        }
    }

    fn file(&mut self, path: &Path) -> Result<(), String> {
        let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
        let name = path.display().to_string();
        self.files += 1;
        let Ok(whole) = serde_json::from_slice::<Value>(&bytes) else {
            let lines = bytes
                .split(|byte| *byte == b'\n')
                .enumerate()
                .filter(|(_, line)| !line.iter().all(u8::is_ascii_whitespace));
            for (index, line) in lines {
                let place = format!("{name} line {}", index + 1);
                match serde_json::from_slice::<Value>(line) {
                    Ok(value) => self.entry(&place, &value),
                    Err(_) => self.problems.push(format!("{place}: not JSON")),
                }
            }
            return Ok(());
        };
        let listed = whole
            .as_array()
            .or_else(|| whole.get("entries").and_then(Value::as_array));
        match listed {
            Some(entries) => {
                for (index, value) in entries.iter().enumerate() {
                    self.entry(&format!("{name} entry {}", index + 1), value);
                }
            }
            None => self.entry(&name, &whole),
        }
        Ok(())
    }

    fn path(&mut self, path: &Path, depth: u32) -> Result<(), String> {
        if !path.is_dir() {
            return self.file(path);
        }
        if depth == 0 {
            return Err(format!("{}: deeper than 8 directories", path.display()));
        }
        let mut inside: Vec<std::path::PathBuf> = std::fs::read_dir(path)
            .map_err(|error| format!("{}: {error}", path.display()))?
            .flatten()
            .map(|entry| entry.path())
            .collect();
        inside.sort();
        inside
            .iter()
            .try_for_each(|inner| self.path(inner, depth - 1))
    }
}

/// The report of `closed` and whether every entry is in its closed form.
fn closed(paths: &[String]) -> Result<(Value, bool), String> {
    let mut found = Closed::default();
    for path in paths {
        found.path(Path::new(path), 8)?;
    }
    let clean = found.problems.is_empty();
    Ok((
        json!({
            "files": found.files,
            "entries": found.entries,
            "segment_items": found.segment_items,
            "kinds": found.kinds,
            "problems": found.problems,
        }),
        clean,
    ))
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
    for entry in value["entries"].as_array().ok_or("no entries")? {
        if entry.get("segment").is_some() {
            return Err("chain takes entries; expand a segment item before the check".into());
        }
        let seq = entry["writer_seq"]
            .as_u64()
            .ok_or("an entry has no writer_seq")?;
        entries.push((seq, entry.clone()));
    }
    Ok(check(&Stream {
        entries,
        floor,
        strict_start: false,
        verify_every: 1,
    }))
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let result = match (args.get(1).map(String::as_str), args.get(2)) {
        (Some("disk"), Some(dir)) => disk(Path::new(dir)),
        (Some("chain"), None) => chain(),
        (Some("closed"), Some(_)) => match closed(&args[2..]) {
            Ok((report, true)) => Ok(report),
            Ok((report, false)) => {
                println!("{report}");
                std::process::exit(1);
            }
            Err(error) => Err(error),
        },
        _ => {
            eprintln!(
                "usage: entry_audit disk DATA_DIR | entry_audit chain < entries.json | entry_audit closed PATH..."
            );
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
