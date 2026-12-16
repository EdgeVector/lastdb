//! Generate the client (`$OUT_DIR/generated.rs`) from the app and owner OpenAPI documents of
//! `contracts/lastdb_api`.
//!
//! Inside the workspace the documents are `../contracts/snapshots/*.openapi.json`, the reviewed
//! contract. A packaged crate has no parent directory, so packaging first copies the two
//! documents into `contract/` (see `lastdb_app_client/README.md`) and the build reads them there.
//! Nothing generated is committed.

use std::path::{Path, PathBuf};

#[path = "build/batch.rs"]
mod batch;
#[path = "build/method.rs"]
mod method;
#[path = "build/model.rs"]
mod model;
#[path = "build/operation.rs"]
mod operation;
#[path = "build/render.rs"]
mod render;

const DOCUMENTS: [&str; 2] = [
    "lastdb-app-api.openapi.json",
    "lastdb-owner-api.openapi.json",
];

/// The directory that holds both documents: the workspace snapshots, else the packaged copy.
fn documents_dir(crate_dir: &Path) -> Result<PathBuf, String> {
    let candidates = [
        crate_dir.join("../contracts/snapshots"),
        crate_dir.join("contract"),
    ];
    candidates
        .into_iter()
        .find(|dir| DOCUMENTS.iter().all(|name| dir.join(name).is_file()))
        .ok_or_else(|| {
            format!(
                "no OpenAPI documents: neither ../contracts/snapshots nor contract/ under {} holds {}",
                crate_dir.display(),
                DOCUMENTS.join(" and ")
            )
        })
}

fn read(path: &Path) -> Result<serde_json::Value, String> {
    let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))
}

fn run() -> Result<(), String> {
    let crate_dir = PathBuf::from(
        std::env::var("CARGO_MANIFEST_DIR")
            .map_err(|error| format!("CARGO_MANIFEST_DIR: {error}"))?,
    );
    let out_dir =
        PathBuf::from(std::env::var("OUT_DIR").map_err(|error| format!("OUT_DIR: {error}"))?);
    let dir = documents_dir(&crate_dir)?;
    let [app, owner] = DOCUMENTS.map(|name| dir.join(name));
    for path in [&app, &owner] {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=build");
    let model = model::build(&read(&app)?, &read(&owner)?)?;
    let text = render::generate(&model)?;
    let target = out_dir.join("generated.rs");
    std::fs::write(&target, text).map_err(|error| format!("{}: {error}", target.display()))
}

fn main() {
    if let Err(error) = run() {
        eprintln!("lastdb_app_client build: {error}");
        std::process::exit(1);
    }
}
