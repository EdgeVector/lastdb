//! Frozen home declaration and bindings to the codecs implemented by other crates.
include!(concat!(env!("OUT_DIR"), "/home_contract.rs"));

const _: () = {
    const fn same(a: &[u8], b: &[u8]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut i = 0;
        while i < a.len() {
            if a[i] != b[i] {
                return false;
            }
            i += 1;
        }
        true
    }

    assert!(STORAGE_HASH_BYTES == lastdb_model::field_key_codec::STORAGE_HASH_BYTES);
    assert!(same(
        STORAGE_HASH_PREFIX,
        lastdb_model::field_key_codec::STORAGE_HASH_PREFIX
    ));
    assert!(RECORD_VALUE_VERSION == lastdb_model::record_value::RECORD_VALUE_VERSION);
    assert!(same(
        FIELD_KEY_CODEC,
        lastdb_model::field_key_codec::KEY_FORMAT
    ));
    assert!(same(
        BLIND_KEY_LABEL,
        lastdb_model::field_key_codec::BLIND_KEY_LABEL
    ));
    assert!(same(
        RUN_DESCRIPTOR.as_bytes(),
        laststore::disk_run::home::RUN_HOME_MARKER.as_bytes()
    ));
};
