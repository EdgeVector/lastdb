//! Prints `contracts/snapshots/lastdb-cloud.openapi.json` to stdout.

fn main() {
    let doc = lastdb_cloud_api::openapi::document();
    let json = serde_json::to_string_pretty(&doc).expect("OpenAPI JSON serializes");
    println!("{json}");
}
