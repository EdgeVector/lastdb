//! Print a LastDB OpenAPI 3.1.0 document:
//! - default: Tier 1 App API (`contracts/snapshots/lastdb-app-api.openapi.json`)
//! - `--owner`: Tier 2 Owner Socket API (`contracts/snapshots/lastdb-owner-api.openapi.json`)
//!
//! CI runs this and refuses a committed snapshot that differs.

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let document = match args.as_slice() {
        [] => lastdb_api::openapi::app_api_document(),
        [flag] if flag == "--owner" => lastdb_api::openapi::owner_api_document(),
        _ => {
            eprintln!("usage: lastdb-api-openapi [--owner]");
            std::process::exit(2);
        }
    };
    let text = serde_json::to_string_pretty(&document).expect("a JSON value encodes");
    println!("{text}");
}
