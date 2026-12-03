//! Prints `contracts/snapshots/exemem-cloud.openapi.json` to stdout.

fn main() {
    let doc = exemem_cloud_api::openapi::document();
    let json = serde_json::to_string_pretty(&doc).expect("OpenAPI JSON serializes");
    println!("{json}");
}
