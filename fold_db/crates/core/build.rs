//! Compile the reviewed storage declaration into the binary. No home is opened here.
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{env, fs, path::PathBuf};

#[derive(Deserialize)]
struct Catalog {
    #[serde(rename = "storage.home")]
    home: Entry,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    status: String,
    file: String,
    sha256: String,
    // The installed-apps job consumes the archive pin. It is never needed at runtime.
    #[serde(rename = "baseline")]
    _baseline: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Home {
    // The daemon implements exactly one reader, also its writer.
    read: [u32; 1],
    write: u32,
    registry_format: u32,
    registry_dir: String,
    registry_file: String,
    data_dir: String,
    marker: String,
    run_dir: String,
    cas_dir: String,
    run_descriptor: String,
    record_profile: u16,
    record_value_version: u8,
    field_key_codec: String,
    blind_key_label: String,
    storage_hash_domain: String,
    storage_hash_bytes: u8,
    database_key_info: String,
    birth_salt_info: String,
    birth_device_info: String,
    owned_content_domain: String,
    home_key_label: String,
    cas_key_label: String,
    native_snapshot_layout: u8,
}

fn read(path: &str) -> String {
    let file = PathBuf::from("../../../contracts").join(path);
    println!("cargo:rerun-if-changed={}", file.display());
    fs::read_to_string(&file).unwrap_or_else(|e| panic!("{}: {e}", file.display()))
}

fn generate(h: &Home, json: &str) -> String {
    assert_eq!(
        h.read,
        [h.write],
        "only a single matching reader and writer exist"
    );
    let marker = format!(
        "format={}\nhome={}\ncas={}\n",
        h.write, h.run_dir, h.cas_dir
    );
    let hash_prefix = format!("{}\0", h.storage_hash_domain).into_bytes();
    let staged = format!(".{}.tmp", h.marker);
    let mut out = format!(
        "pub const DECLARATION: &str = {json:?};\n\
         pub const HOME_FORMAT: u32 = {};\n\
         pub const STORAGE_HASH_PREFIX: &[u8] = &{hash_prefix:?};\n\
         pub const STORAGE_HASH_BYTES: usize = {};\n\
         pub const REGISTRY_FORMAT: u32 = {};\n\
         pub const RECORD_PROFILE: u16 = {};\n\
         pub const RECORD_VALUE_VERSION: u8 = {};\n\
         pub const NATIVE_SNAPSHOT_LAYOUT: u8 = {};\n\
         pub const RECORD_NODE_BYTES: &[u8] = b{marker:?};\n\
         pub const STAGED_NODE_MARKER: &str = {staged:?};\n",
        h.write,
        h.storage_hash_bytes,
        h.registry_format,
        h.record_profile,
        h.record_value_version,
        h.native_snapshot_layout
    );
    for (name, value) in [
        ("NODE_MARKER", &h.marker),
        ("RUN_DIR", &h.run_dir),
        ("CAS_DIR", &h.cas_dir),
        ("REGISTRY_DIR", &h.registry_dir),
        ("REGISTRY_FILE", &h.registry_file),
        ("DATA_DIR", &h.data_dir),
        ("RUN_DESCRIPTOR", &h.run_descriptor),
    ] {
        assert!(
            !value.is_empty()
                && !value.starts_with('.')
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b)),
            "{name} must be a single path component"
        );
        out.push_str(&format!("pub const {name}: &str = {value:?};\n"));
    }
    for (name, value) in [
        ("FIELD_KEY_CODEC", &h.field_key_codec),
        ("BLIND_KEY_LABEL", &h.blind_key_label),
        ("DATABASE_KEY_INFO", &h.database_key_info),
        ("BIRTH_SALT_INFO", &h.birth_salt_info),
        ("BIRTH_DEVICE_INFO", &h.birth_device_info),
        ("OWNED_CONTENT_DOMAIN", &h.owned_content_domain),
        ("HOME_KEY_LABEL", &h.home_key_label),
        ("CAS_KEY_LABEL", &h.cas_key_label),
    ] {
        assert!(
            !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()),
            "{name}"
        );
        out.push_str(&format!("pub const {name}: &[u8] = b{value:?};\n"));
    }
    out
}

fn main() {
    let catalog: Catalog = serde_json::from_str(&read("catalog.json")).expect("contract catalog");
    let entry = catalog.home;
    assert_eq!(entry.status, "frozen");
    let number: u32 = entry
        .file
        .strip_prefix("storage/home-")
        .and_then(|s| s.strip_suffix(".json"))
        .and_then(|s| s.parse().ok())
        .expect("versioned storage declaration");
    assert_eq!(entry.file, format!("storage/home-{number}.json"));
    let json = read(&entry.file);
    assert_eq!(
        format!("{:x}", Sha256::digest(json.as_bytes())),
        entry.sha256,
        "frozen storage declaration changed"
    );
    let home: Home = serde_json::from_str(&json).expect("home format declaration");
    assert_eq!(home.write, number);
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo OUT_DIR"));
    fs::write(out.join("home_contract.rs"), generate(&home, &json)).expect("write home contract");
}
