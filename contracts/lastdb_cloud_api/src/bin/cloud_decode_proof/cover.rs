//! Round-trip one mocked success body through status-based decode.

use std::collections::BTreeSet;

use lastdb_cloud_api::decode::decode_json_reply;
use lastdb_cloud_api::error::CloudApiError;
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
        panic!("{name}: a success body also decodes as the refusal type");
    }
    covered.insert(name.to_owned());
}
