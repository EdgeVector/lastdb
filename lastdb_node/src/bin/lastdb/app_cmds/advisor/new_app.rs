//! `lastdb app new` — scaffold a minimal, public-safe LastDB app checkout.

use crate::cli_defs::AppNewArgs;
use app_identity_crypto::valid_app_id;
use lastdb_api::access::{ManifestAccess, ManifestNameList, ManifestSchemaSide};
use lastdb_api::local::{
    AppAudience, AppInstall, AppManifest, AppMetadata, AppSkill, InstallLink, InstallStep,
};
use lastdb_api::{
    DatabasesSchema, DeclaredSchemaType, EmptyObject, SchemaFieldValueType,
    SchemaRecordKeyDefinition, SchemaRecordKeyKind, SchemaRecordKeys,
};
use serde::Serialize;
use std::collections::BTreeMap;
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

fn manifest(app_id: &str) -> AppManifest {
    let schema = format!("{app_id}/Note");
    let launcher = format!("bin/{app_id}");
    let step = |argv: Vec<String>, timeout_s: u64| InstallStep {
        argv,
        timeout_s,
        accept_exit: vec![0],
    };
    let fields = [
        ("note_id", "Stable opaque identifier of this note."),
        ("note_text", "Body of the note."),
    ];
    AppManifest {
        app_id: app_id.to_owned(),
        version: "0.1.0".to_owned(),
        app_api_version: lastdb_api::APP_API_VERSION,
        source: None,
        audience: AppAudience::Public,
        metadata: AppMetadata {
            display_name: app_id.to_owned(),
            description: format!("LastDB app {app_id}."),
            homepage_url: None,
        },
        run: None,
        install: AppInstall {
            prepare: vec![step(
                vec!["bun".into(), "install".into(), "--frozen-lockfile".into()],
                300,
            )],
            post_install: Vec::new(),
            uninstall: Vec::new(),
            probe: vec![step(vec![format!("./{launcher}"), "--version".into()], 10)],
            links: vec![InstallLink {
                source: launcher,
                command: app_id.to_owned(),
            }],
            requires: Vec::new(),
            background: Vec::new(),
        },
        access: ManifestAccess {
            read: ManifestSchemaSide::Names(ManifestNameList(vec![schema.clone()])),
            write: ManifestSchemaSide::Names(ManifestNameList(vec![schema])),
            extensions: ManifestNameList(Vec::new()),
        },
        schemas: vec![DatabasesSchema {
            name: "Note".to_owned(),
            descriptive_name: None,
            purpose_statement: Some("A short note owned by this app.".to_owned()),
            schema_type: Some(DeclaredSchemaType::Hash),
            record_keys: SchemaRecordKeys {
                primary: SchemaRecordKeyDefinition {
                    kind: SchemaRecordKeyKind::Hash,
                    allow_absent: None,
                    range_type: None,
                },
                alternates: EmptyObject::default(),
            },
            file_required: false,
            fields: fields.iter().map(|(name, _)| (*name).to_owned()).collect(),
            field_classifications: BTreeMap::new(),
            field_descriptions: fields
                .iter()
                .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
                .collect(),
            field_interest_categories: BTreeMap::new(),
            field_types: fields
                .iter()
                .map(|(name, _)| ((*name).to_owned(), SchemaFieldValueType::String))
                .collect(),
            field_keys: BTreeMap::new(),
            field_hashes: BTreeMap::new(),
            field_versions: BTreeMap::new(),
            field_declarations: BTreeMap::new(),
            identity_hash: None,
            identity_hash_algo_version: None,
            owner_app_id: None,
        }],
        skills: BTreeMap::from([(
            "notes-usage".to_owned(),
            AppSkill {
                path: format!("{SKILL_DIR}/SKILL.md"),
                description: "Create a note and verify its readback in the LastDB starter app."
                    .to_owned(),
            },
        )]),
        dependencies: BTreeMap::new(),
        contract_surfaces: Vec::new(),
        indexers: Vec::new(),
        indexer: None,
        uses: Vec::new(),
    }
}

/// The scaffold's `package.json`.
#[derive(Serialize)]
struct PackageJson {
    name: String,
    version: &'static str,
    private: bool,
    #[serde(rename = "type")]
    module_type: &'static str,
    dependencies: BTreeMap<&'static str, &'static str>,
}

fn package_json(app_id: &str) -> PackageJson {
    PackageJson {
        name: app_id.to_owned(),
        version: "0.1.0",
        private: true,
        module_type: "module",
        dependencies: BTreeMap::from([("@lastdb/app-sdk", SDK_VERSION)]),
    }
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

  const db = connect({ appId, socketPath });
  await db.checkVersion();
  const id = randomUUID();
  const key = { hash: id };
  const write = await db.write({
    mutations: [{ schema, op: 'create', key, record: { note_id: id, note_text: text } }],
  });
  if (write.status !== 'applied') {
    throw new Error(`Expected a local write to apply, received ${write.status}.`);
  }

  const { results: [result] } = await db.read({ reads: [{ schema, key }] });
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
