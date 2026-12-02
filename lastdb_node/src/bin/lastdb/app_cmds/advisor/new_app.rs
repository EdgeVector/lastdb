//! `lastdb app new` — scaffold a minimal LastDB app checkout.

use crate::cli_defs::AppNewArgs;
use app_identity_crypto::valid_app_id;
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};

const SDK_VERSION: &str = "0.25.0";

pub(crate) fn create(args: AppNewArgs) -> Result<(), String> {
    if !valid_app_id(&args.app_id) {
        return Err(format!("invalid app_id '{}'", args.app_id));
    }
    let root = args.dir.unwrap_or_else(|| PathBuf::from(&args.app_id));
    if root.exists() {
        return Err(format!(
            "refusing to overwrite existing path {}",
            root.display()
        ));
    }
    fs::create_dir_all(root.join(".github/workflows")).map_err(|e| e.to_string())?;
    fs::create_dir_all(root.join(".last-stack")).map_err(|e| e.to_string())?;
    write_file(
        &root.join("lastdb-app.json"),
        &serde_json::to_vec_pretty(&manifest(&args.app_id)).map_err(|e| e.to_string())?,
    )?;
    write_file(
        &root.join("package.json"),
        &serde_json::to_vec_pretty(&package_json(&args.app_id)).map_err(|e| e.to_string())?,
    )?;
    write_file(
        &root.join(".last-stack/package.json"),
        &serde_json::to_vec_pretty(&stack_package(&args.app_id)).map_err(|e| e.to_string())?,
    )?;
    write_file(
        &root.join(".github/workflows/ci-required.yml"),
        workflow_yaml().as_bytes(),
    )?;
    println!("Created LastDB app scaffold at {}", root.display());
    println!("Next: design schemas with `lastdb app review`, then publish.");
    Ok(())
}

fn manifest(app_id: &str) -> serde_json::Value {
    let schema = format!("{app_id}/Note");
    json!({
        "app_id": app_id,
        "version": "0.1.0",
        "audience": "public",
        "metadata": {
            "display_name": app_id,
            "description": format!("LastDB app {app_id}.")
        },
        "dependencies": [],
        "access": {
            "read": [schema],
            "write": [schema],
            "extensions": []
        },
        "schemas": [{
            "name": "Note",
            "purpose_statement": "A short note owned by this app.",
            "record_keys": { "primary": { "kind": "hash" }, "alternates": {} },
            "fields": {
                "note_id": {
                    "type": "String",
                    "description": "Stable opaque identifier of this note."
                },
                "note_text": {
                    "type": "String",
                    "description": "Body of the note."
                }
            }
        }]
    })
}

fn package_json(app_id: &str) -> serde_json::Value {
    json!({
        "name": app_id,
        "version": "0.1.0",
        "private": true,
        "type": "module",
        "dependencies": {
            "@lastdb/app-sdk": SDK_VERSION
        }
    })
}

fn stack_package(app_id: &str) -> serde_json::Value {
    json!({
        "artifacts": [{
            "app": app_id,
            "paths": ["lastdb-app.json", "package.json"],
            "platform": "any"
        }]
    })
}

fn workflow_yaml() -> String {
    // Existing apps call last-stack's registry package job for publish and
    // EdgeVector/.github app-ci-rules as the qualify gate on every PR.
    r#"name: ci-required

on:
  pull_request:
    branches: [main]
  push:
    branches: [main]
  workflow_dispatch:

permissions:
  contents: read

jobs:
  qualify:
    name: qualify
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: "22"
      - name: Install dependencies
        run: npm install
      - name: App CI rules
        uses: EdgeVector/.github/app-ci-rules@f250aa7f93f92e9d6876fbedbb097a7c5e145f95
        with:
          fail-on-findings: "true"
      - name: Manifest is JSON
        run: python3 -m json.tool lastdb-app.json > /dev/null

  ci-required:
    name: ci-required
    if: ${{ always() }}
    needs: [qualify]
    runs-on: ubuntu-24.04
    steps:
      - name: Require qualify to succeed
        env:
          RESULT: ${{ needs.qualify.result }}
        run: test "$RESULT" = success

  publish:
    name: publish
    needs: [ci-required]
    if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}
    permissions:
      contents: read
    uses: EdgeVector/last-stack/.github/workflows/registry-app-package.yml@main
    with:
      config: .last-stack/package.json
"#
    .to_owned()
}

fn write_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    fs::write(path, bytes).map_err(|e| format!("cannot write {}: {e}", path.display()))
}
