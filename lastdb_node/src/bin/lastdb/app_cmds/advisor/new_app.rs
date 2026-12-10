//! `lastdb app new` — scaffold a minimal, public-safe LastDB app checkout.

use crate::cli_defs::AppNewArgs;
use app_identity_crypto::valid_app_id;
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};

const SDK_VERSION: &str = "0.29.1";
const SKILL_DIR: &str = "skills/notes-usage";
const SKILL: &str = include_str!("../../../../../../scripts/dev/starter-skill.md");

pub(crate) fn create(args: AppNewArgs) -> Result<(), String> {
    if !is_valid_scaffold_app_id(&args.app_id) {
        return Err(format!(
            "invalid app_id '{}': use 1-40 lowercase letters, digits, or hyphens, beginning with a letter",
            args.app_id
        ));
    }
    let root = args.dir.unwrap_or_else(|| PathBuf::from(&args.app_id));
    if root.exists() {
        return Err(format!(
            "refusing to overwrite existing path {}",
            root.display()
        ));
    }
    fs::create_dir_all(root.join(".github/workflows")).map_err(|e| e.to_string())?;
    fs::create_dir_all(root.join("bin")).map_err(|e| e.to_string())?;
    fs::create_dir_all(root.join(SKILL_DIR)).map_err(|e| e.to_string())?;
    write_file(
        &root.join("lastdb-app.json"),
        &serde_json::to_vec_pretty(&manifest(&args.app_id)).map_err(|e| e.to_string())?,
    )?;
    write_file(
        &root.join("package.json"),
        &serde_json::to_vec_pretty(&package_json(&args.app_id)).map_err(|e| e.to_string())?,
    )?;
    write_file(&root.join("app.ts"), starter_app().as_bytes())?;
    write_file(
        &root.join(SKILL_DIR).join("SKILL.md"),
        SKILL.replace("@APP_ID@", &args.app_id).as_bytes(),
    )?;
    write_file(&root.join(".gitignore"), b"node_modules/\n")?;
    let launcher = root.join("bin").join(&args.app_id);
    write_executable(&launcher, starter_launcher().as_bytes())?;
    write_file(
        &root.join(".github/workflows/ci-required.yml"),
        workflow_yaml(&args.app_id).as_bytes(),
    )?;
    println!("Created LastDB app scaffold at {}", root.display());
    println!("Next:");
    println!("  cd {}", root.display());
    println!("  bun install");
    println!("  lastdb app review lastdb-app.json");
    println!("  lastdb dev check");
    println!("  # Initialize git, commit, and add an HTTPS origin remote (.git), then:");
    println!("  lastdb app publish --manifest lastdb-app.json --channel next --dry-run --json");
    Ok(())
}

fn is_valid_scaffold_app_id(value: &str) -> bool {
    valid_app_id(value) && value.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
}

fn manifest(app_id: &str) -> serde_json::Value {
    let schema = format!("{app_id}/Note");
    let launcher = format!("bin/{app_id}");
    json!({
        "app_id": app_id,
        "version": "0.1.0",
        "audience": "public",
        "metadata": {
            "display_name": app_id,
            "description": format!("LastDB app {app_id}.")
        },
        "dependencies": {},
        "skills": {
            "notes-usage": {
                "path": format!("{SKILL_DIR}/SKILL.md"),
                "description": "Create a note and verify its readback in the LastDB starter app."
            },
        },
        "access": {
            "read": [schema],
            "write": [schema],
            "extensions": []
        },
        "schemas": [{
            "name": "Note",
            "purpose_statement": "A short note owned by this app.",
            "schema_type": "Hash",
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
        }],
        "install": {
            "prepare": [{ "argv": ["bun", "install", "--frozen-lockfile"], "timeout_s": 300 }],
            "links": [{ "source": launcher, "command": app_id }],
            "probe": [{ "argv": [format!("./{launcher}"), "--version"], "timeout_s": 10 }]
        }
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

fn starter_app() -> &'static str {
    r#"import { randomUUID } from 'node:crypto';
import { connect } from '@lastdb/app-sdk';
import manifest from './lastdb-app.json';

const appId = manifest.app_id;
const schema = `${appId}/Note`;
const [command, text] = process.argv.slice(2);

if (command === '--version') {
  console.log(`${appId} ${manifest.version}`);
} else if (command === 'roundtrip' && text !== undefined) {
  const socketPath = process.env.LASTDB_SOCKET_PATH;
  if (!socketPath || process.env.LASTDB_APP !== appId) {
    throw new Error(`Run as ${appId} through lastdb dev exec or install it from the registry.`);
  }

  const db = await connect({ appId, socketPath });
  const id = randomUUID();
  const key = { hash: id };
  const write = await db.write([
    { schema, op: 'create', key, record: { note_id: id, note_text: text } },
  ]);
  if (write.status !== 'applied') {
    throw new Error(`Expected a local write to apply, received ${write.status}.`);
  }

  const [result] = await db.read([{ schema, key }]);
  if (result && 'error' in result) {
    throw new Error(`${result.error.code}: ${result.error.message}`);
  }
  const note = result && 'records' in result ? result.records[0] : undefined;
  if (note === undefined || note.record.note_text !== text) {
    throw new Error('The note read by key differs from the note just written.');
  }
  console.log(note.record.note_text);
} else {
  console.error(`Usage: ${appId} --version | roundtrip <text>`);
  process.exitCode = 2;
}
"#
}

fn starter_launcher() -> &'static str {
    "#!/bin/sh\nset -eu\ncd \"$(dirname \"$0\")/..\"\nexec bun ./app.ts \"$@\"\n"
}

fn workflow_yaml(app_id: &str) -> String {
    format!(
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
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7
        with:
          persist-credentials: false
      - uses: oven-sh/setup-bun@0c5077e51419868618aeaa5fe8019c62421857d6 # v2
      - name: Install dependencies
        run: bun install
      - name: Manifest is JSON
        run: python3 -m json.tool lastdb-app.json > /dev/null
      - name: Probe starter command
        run: ./bin/{app_id} --version

  ci-required:
    name: ci-required
    if: ${{{{ always() }}}}
    needs: [qualify]
    runs-on: ubuntu-24.04
    steps:
      - name: Require qualify to succeed
        env:
          RESULT: ${{{{ needs.qualify.result }}}}
        run: test "$RESULT" = success
"#
    )
}

fn write_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    fs::write(path, bytes).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

fn write_executable(path: &Path, bytes: &[u8]) -> Result<(), String> {
    write_file(path, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("cannot chmod {}: {e}", path.display()))?;
    }
    Ok(())
}
