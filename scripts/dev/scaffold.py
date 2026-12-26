"""Generate an SDK app that uses the same manifest in development and in the registry."""


STARTER_SDK_VERSION = "7.20.0"
# The app API version a scaffolded app declares. The SDK has its own SemVer, so its major is not this.
STARTER_APP_API_VERSION = 6
STARTER_SKILL_DIR = "skills/notes-usage"

STARTER_APP = """\
import { randomUUID } from 'node:crypto';
import { connectApp } from '@lastdb/app-sdk';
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

  const db = connectApp({ appId, socketPath });
  const id = randomUUID();
  const key = { hash: id };
  const write = await db.write({
    mutations: [{ schema, op: 'create', key, record: { note_id: id, note_text: text } }],
  });
  if (write.status !== 'applied') {
    throw new Error(`Expected a local write to apply, received ${write.status}.`);
  }

  const { results: [result] } = await db.read({ reads: [{ kind: 'key', schema, key }] });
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
"""

STARTER_LAUNCHER = """\
#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec bun ./app.ts "$@"
"""


def starter_manifest(app_id):
    schema = f"{app_id}/Note"
    launcher = f"bin/{app_id}"
    return {
        "app_id": app_id,
        "version": "0.1.0",
        "app_api_version": STARTER_APP_API_VERSION,
        "audience": "public",
        "metadata": {
            "display_name": app_id,
            "description": f"LastDB app {app_id}.",
        },
        "dependencies": {},
        "skills": {
            "notes-usage": {
                "path": f"{STARTER_SKILL_DIR}/SKILL.md",
                "description": "Create a note and verify its readback in the LastDB starter app.",
            },
        },
        "access": {"read": [schema], "write": [schema], "extensions": []},
        "schemas": [{
            "name": "Note",
            "purpose_statement": "A short note owned by this app.",
            "record_keys": {"primary": {"kind": "hash"}},
            "fields": {
                "note_id": {"type": "string", "description": "Stable opaque identifier of this note."},
                "note_text": {"type": "string", "description": "Body of the note."},
            },
        }],
        "install": {
            "prepare": [{"argv": ["bun", "install", "--frozen-lockfile"], "timeout_ms": 300_000}],
            "links": [{"source": launcher, "command": app_id}],
            "probe": [{"argv": [f"./{launcher}", "--version"], "timeout_ms": 10_000}],
        },
    }


def starter_workflow(app_id):
    return f"""\
name: ci-required

# Source checks here. LastDB product gates call the shared EdgeVector/.github workflow.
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
        run: bun install --frozen-lockfile
      - name: Manifest is JSON
        run: python3 -m json.tool lastdb-app.json > /dev/null
      - name: Probe starter command
        run: ./bin/{app_id} --version

  lastdb-gates:
    name: LastDB product gates
    uses: EdgeVector/.github/.github/workflows/app-lastdb-gates.yml@d449647f04e8ff727484074a7ec23053bc2d6d7e
    with:
      command: bash scripts/product-gate.sh
      bun-version: "1.3.14"
      required-job-name: lastdb-gates-required

  ci-required:
    name: ci-required
    if: ${{{{ always() }}}}
    needs: [qualify, lastdb-gates]
    runs-on: ubuntu-24.04
    steps:
      - name: Require source and development gates
        env:
          QUALIFY: ${{{{ needs.qualify.result }}}}
          GATES: ${{{{ needs.lastdb-gates.result }}}}
        run: |
          test "$QUALIFY" = success
          test "$GATES" = success
"""


def starter_publish_workflow():
    return """\
name: Publish app

on:
  workflow_run:
    workflows: [ci-required]
    types: [completed]
    branches: [main]
  workflow_dispatch:
    inputs:
      channel:
        description: "Target track: auto (next then Homebrew-qualified stable), next, or stable"
        required: true
        type: choice
        options: [auto, next, stable]
        default: auto
      skip_if_unchanged:
        description: "Skip a channel when the manifest version is already listed on it"
        required: false
        type: boolean
        default: true

permissions:
  contents: read
  checks: read
  actions: read

concurrency:
  group: publish-app-${{ github.ref }}
  cancel-in-progress: false

jobs:
  publish:
    name: Publish and promote
    # app-ci-rules-ok: registry publish runs only from protected main after compatibility CI passes
    if: ${{ (github.event_name == 'workflow_run' && github.event.workflow_run.event == 'push' && github.event.workflow_run.conclusion == 'success' && github.event.workflow_run.head_branch == 'main' && github.event.workflow_run.head_repository.full_name == github.repository) || (github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main') }}
    uses: EdgeVector/.github/.github/workflows/app-publish.yml@d449647f04e8ff727484074a7ec23053bc2d6d7e
    with:
      checkout-ref: ${{ github.event.workflow_run.head_sha || github.sha }}
      skip-if-unchanged: ${{ github.event_name != 'workflow_dispatch' || inputs.skip_if_unchanged }}
      require-main-tip: ${{ github.event_name == 'workflow_run' }}
      require-check-name: ci-required
      publish-next: ${{ github.event_name == 'workflow_run' || inputs.channel == 'auto' || inputs.channel == 'next' }}
      promote-stable: ${{ github.event_name == 'workflow_run' || inputs.channel == 'auto' || inputs.channel == 'stable' }}
    secrets:
      publish-key: ${{ secrets.LASTDB_PUBLISH_KEY }}
"""


STARTER_PRODUCT_GATE = """\
#!/usr/bin/env bash
# Product proof for the starter app on the LastDB channel under test.
set -euo pipefail
test -n "${LASTDB_BIN:-}"
export PATH="$LASTDB_BIN:$PATH"
app_id="$(python3 -c 'import json; print(json.load(open("lastdb-app.json"))["app_id"])')"
bun install --frozen-lockfile
lastdb dev check --json
lastdb dev up --json >/dev/null
trap 'lastdb dev down --delete >/dev/null 2>&1 || true' EXIT
lastdb dev install owner .
lastdb dev exec --as-app "$app_id" owner -- "./bin/$app_id" roundtrip 'starter gate'
"""


def init_app(app_id):
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", app_id):
        raise ValueError("use an app id of 1–40 lowercase letters, digits or hyphens, beginning with a letter")
    target = Path.cwd() / app_id
    if target.exists() or target.is_symlink():
        raise ValueError(f"{target} already exists")
    with tempfile.TemporaryDirectory(prefix=".lastdb-init-", dir=target.parent) as temporary:
        source = Path(temporary) / "app"
        (source / ".github" / "workflows").mkdir(parents=True)
        (source / "bin").mkdir(parents=True)
        (source / STARTER_SKILL_DIR).mkdir(parents=True)
        package = {
            "name": app_id,
            "version": "0.1.0",
            "private": True,
            "type": "module",
            "dependencies": {"@lastdb/app-sdk": STARTER_SDK_VERSION},
        }
        for name, value in (("lastdb-app.json", starter_manifest(app_id)), ("package.json", package)):
            (source / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
        (source / "app.ts").write_text(STARTER_APP, encoding="utf-8")
        (source / STARTER_SKILL_DIR / "SKILL.md").write_text(
            STARTER_SKILL.replace("@APP_ID@", app_id), encoding="utf-8"
        )
        (source / ".gitignore").write_text("node_modules/\n", encoding="utf-8")
        (source / ".github" / "workflows" / "ci-required.yml").write_text(
            starter_workflow(app_id), encoding="utf-8"
        )
        (source / ".github" / "workflows" / "publish-app.yml").write_text(
            starter_publish_workflow(), encoding="utf-8"
        )
        (source / "scripts").mkdir(parents=True)
        gate = source / "scripts" / "product-gate.sh"
        gate.write_text(STARTER_PRODUCT_GATE, encoding="utf-8")
        gate.chmod(0o755)
        launcher = source / "bin" / app_id
        launcher.write_text(STARTER_LAUNCHER, encoding="utf-8")
        launcher.chmod(0o755)
        # Reserve the name before moving the populated directory into place.
        target.mkdir()
        try:
            source.rename(target)
        except OSError:
            target.rmdir()
            raise

    print(f"Created {target}")
    print(f"cd {app_id}")
    print("bun install")
    print("lastdb dev up")
    print("lastdb dev install owner .")
    print(f"lastdb dev exec --as-app {app_id} owner -- ./bin/{app_id} roundtrip 'Hello LastDB'")
    print("lastdb dev check --json")
    print("# Commit the app and bun.lock in Git. Add an HTTPS origin ending in .git.")
    print("lastdb dev exec owner -- lastdb app publish --manifest lastdb-app.json --channel next --dry-run --json")
    print("lastdb dev down")
