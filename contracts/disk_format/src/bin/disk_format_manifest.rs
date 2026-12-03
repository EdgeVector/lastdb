//! Print the canonical LastDB Disk Format manifest JSON
//! (`contracts/snapshots/disk-format.manifest.json`). CI runs this and refuses
//! a committed snapshot that differs.

fn main() {
    let document = disk_format::manifest::disk_format_manifest();
    let text = serde_json::to_string_pretty(&document).expect("a JSON value encodes");
    println!("{text}");
}
