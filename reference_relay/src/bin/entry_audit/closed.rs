//! `entry_audit closed`: exported entries against the closed form of their kinds.

use std::collections::BTreeMap;
use std::path::Path;

use mutation_log::read_closed_entry;
use serde_json::{json, Value};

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
        // A stored row (`relay_protocol::StoredRow`) is checked as the item it holds.
        let unwrapped;
        let value = if value.get("row").is_some() && value.get("kind").is_none() {
            match crate::stored_row(value.clone()) {
                Ok(item) => {
                    unwrapped = item;
                    &unwrapped
                }
                Err(problem) => {
                    self.problems.push(format!("{place}: {problem}"));
                    return;
                }
            }
        } else {
            value
        };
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
pub(crate) fn closed(paths: &[String]) -> Result<(Value, bool), String> {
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
