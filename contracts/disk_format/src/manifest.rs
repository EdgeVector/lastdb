//! Machine-readable manifest generator for `contracts/snapshots/disk-format.manifest.json`.
//!
//! Nothing here names a constant or a stored type. The constant sections come from the
//! `manifest_consts!` block of each constants module, and the `stored` and `schemas` sections
//! come from the one list in [`crate::stored`].

use serde_json::{json, Map, Value};

use crate::{binary, crypto, kv, layout, versions};

/// Marker recorded in `generated_by` so CI diff tools identify crate-generated manifests.
pub const GENERATED_MARK: &str = "Generated from the disk_format crate";

/// The manifest form of one constant.
pub trait ManifestValue {
    fn manifest_value(&self) -> Value;
}

fn bytes_value(bytes: &[u8]) -> Value {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    json!({ "utf8": String::from_utf8_lossy(bytes), "hex": hex })
}

impl ManifestValue for &str {
    fn manifest_value(&self) -> Value {
        Value::from(*self)
    }
}

impl ManifestValue for &[u8] {
    fn manifest_value(&self) -> Value {
        bytes_value(self)
    }
}

impl<const N: usize> ManifestValue for &[u8; N] {
    fn manifest_value(&self) -> Value {
        bytes_value(self.as_slice())
    }
}

impl<const N: usize> ManifestValue for [u8; N] {
    fn manifest_value(&self) -> Value {
        bytes_value(self.as_slice())
    }
}

impl ManifestValue for &[&str] {
    fn manifest_value(&self) -> Value {
        Value::from(self.to_vec())
    }
}

impl<const N: usize> ManifestValue for [&str; N] {
    fn manifest_value(&self) -> Value {
        Value::from(self.to_vec())
    }
}

impl ManifestValue for char {
    fn manifest_value(&self) -> Value {
        Value::from(self.to_string())
    }
}

macro_rules! number_values {
    ($($ty:ty),*) => {
        $(impl ManifestValue for $ty {
            fn manifest_value(&self) -> Value {
                Value::from(*self)
            }
        })*
    };
}
number_values!(u8, u16, u32, u64, usize);

/// Build the complete canonical LastDB Disk Format manifest JSON document.
#[must_use]
pub fn disk_format_manifest() -> Value {
    let (stored, schemas) = crate::stored::sections();
    let mut document = Map::new();
    document.insert("manifest_version".into(), json!(2));
    document.insert(
        "generated_by".into(),
        Value::from(format!(
            "{GENERATED_MARK} by `cargo run -p disk_format --features schema --bin disk-format-manifest`. Do not edit: change the definitions under `contracts/disk_format`."
        )),
    );
    document.insert("versions".into(), versions::manifest_entries().into());
    document.insert("binary_formats".into(), binary::manifest_entries().into());
    document.insert("crypto_domains".into(), crypto::manifest_entries().into());
    document.insert("layout".into(), layout::manifest_entries().into());
    document.insert("kv".into(), kv::manifest_entries().into());
    document.insert("snapshot".into(), crate::snapshot::manifest_section());
    document.insert("stored".into(), stored);
    document.insert("schemas".into(), schemas);
    Value::Object(document)
}
