//! `manifest_consts!`: the one way to declare a constant of this contract.
//!
//! A constants module (`binary`, `crypto`, `kv`, `layout`, `versions`) declares every public
//! constant inside one `manifest_consts!` block. The block emits the constants unchanged and,
//! with feature `schema`, a `manifest_entries()` function that lists each one by name. The
//! manifest prints that list, so a constant cannot exist without being in the manifest.
//! `scripts/lints/disk_manifest.py` refuses a `pub const` of those modules outside the block.

/// Declare public constants and list them for the manifest.
macro_rules! manifest_consts {
    ($( $(#[$meta:meta])* pub const $name:ident : $ty:ty = $value:expr; )*) => {
        $( $(#[$meta])* pub const $name: $ty = $value; )*

        /// Every constant of this module by name, in declaration order.
        #[cfg(feature = "schema")]
        #[must_use]
        pub(crate) fn manifest_entries() -> serde_json::Map<String, serde_json::Value> {
            let mut entries = serde_json::Map::new();
            $(
                entries.insert(
                    stringify!($name).to_owned(),
                    $crate::manifest::ManifestValue::manifest_value(&$name),
                );
            )*
            entries
        }
    };
}
