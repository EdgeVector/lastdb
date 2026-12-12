//! Round-trip one mocked success body through status-based decode.

use std::collections::BTreeSet;

use lastdb_cloud_api::auth::CloudApiError;
use lastdb_cloud_api::decode::decode_json_reply;
use serde::de::DeserializeOwned;
use serde::Serialize;

pub fn cover<T: Serialize + DeserializeOwned>(
    covered: &mut BTreeSet<String>,
    name: &str,
    value: &T,
) {
    let bytes = serde_json::to_vec(value).unwrap_or_else(|e| panic!("{name}: serialize: {e}"));
    decode_json_reply::<T>(200, &bytes).unwrap_or_else(|e| panic!("{name}: 200 decode: {e:?}"));
    if serde_json::from_slice::<CloudApiError>(&bytes).is_ok() {
        let keys = success_keys(&bytes);
        let allowed = BTreeSet::from([
            "ok".to_owned(),
            "code".to_owned(),
            "error".to_owned(),
            "message".to_owned(),
            "field".to_owned(),
            "check".to_owned(),
        ]);
        if !keys.is_subset(&allowed) {
            panic!("{name}: success body parsed as CloudApiError despite extra fields {keys:?}");
        }
    }
    covered.insert(name.to_owned());
}

fn success_keys(bytes: &[u8]) -> BTreeSet<String> {
    match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(serde_json::Value::Object(map)) => map.keys().cloned().collect(),
        _ => BTreeSet::new(),
    }
}
