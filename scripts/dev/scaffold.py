"""Generate an SDK app that uses the same manifest in development and in the registry."""


STARTER_SDK_VERSION = "0.26.0"
STARTER_SDK = (
    f"https://github.com/EdgeVector/lastdb/releases/download/sdk-v{STARTER_SDK_VERSION}"
    f"/lastdb-app-sdk-{STARTER_SDK_VERSION}.tgz"
)

STARTER_APP = """\
import { randomUUID } from 'node:crypto';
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
  const key = { hash: randomUUID() };
  const write = await db.write([{ schema, op: 'create', key, record: { note_text: text } }]);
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
        "audience": "public",
        "dependencies": [],
        "access": {"read": [schema], "write": [schema], "extensions": []},
        "schemas": [{
            "name": "Note",
            "purpose_statement": "A note created by this app.",
            "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
            "fields": {"note_text": {"type": "String", "description": "Text of the note."}},
        }],
        "install": {
            "prepare": [{"argv": ["bun", "install", "--frozen-lockfile"], "timeout_s": 300}],
            "links": [{"source": launcher, "command": app_id}],
            "probe": [{"argv": [f"./{launcher}", "--version"], "timeout_s": 10}],
        },
    }


def init_app(app_id):
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", app_id):
        raise ValueError("use an app id of 1–40 lowercase letters, digits or hyphens, beginning with a letter")
    target = Path.cwd() / app_id
    if target.exists() or target.is_symlink():
        raise ValueError(f"{target} already exists")
    with tempfile.TemporaryDirectory(prefix=".lastdb-init-", dir=target.parent) as temporary:
        source = Path(temporary) / "app"
        (source / "bin").mkdir(parents=True)
        package = {"name": app_id, "private": True, "type": "module",
                   "dependencies": {"@lastdb/app-sdk": STARTER_SDK}}
        for name, value in (("lastdb-app.json", starter_manifest(app_id)), ("package.json", package)):
            (source / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
        (source / "app.ts").write_text(STARTER_APP, encoding="utf-8")
        (source / ".gitignore").write_text("node_modules/\n", encoding="utf-8")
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
