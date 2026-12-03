//! Print the LastDB App API OpenAPI 3.1.0 document, which
//! `contracts/snapshots/lastdb-app-api.openapi.json` holds. CI runs this and
//! refuses a committed snapshot that differs.

fn main() {
    let document = lastdb_api::openapi::app_api_document();
    let text = serde_json::to_string_pretty(&document).expect("a JSON value encodes");
    println!("{text}");
}
