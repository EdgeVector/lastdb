//! Print a LastDB OpenAPI 3.1.0 document:
//! - default: the app socket API (`contracts/snapshots/lastdb-app-api.openapi.json`)
//! - `--owner`: the owner socket API (`contracts/snapshots/lastdb-owner-api.openapi.json`)
//!
//! CI runs this and refuses a committed snapshot that differs.

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let document = match args.as_slice() {
        [] => lastdb_api_openapi::openapi::app_api_document(),
        [flag] if flag == "--owner" => lastdb_api_openapi::openapi::owner_api_document(),
        _ => {
            eprintln!("usage: lastdb-api-openapi [--owner]");
            std::process::exit(2);
        }
    };
    let text = serde_json::to_string_pretty(&document).expect("a JSON value encodes");
    println!("{text}");
}
