#!/usr/bin/env python3
"""The TypeScript app SDK (`@lastdb/app-sdk`) against a real node.

Starts one fresh daemon with synthetic records and runs `ts_sdk_proof.mjs`
against the built `lastdb_app_sdk/dist/index.js` on both the owner socket and
the granted app socket (`apps.sock`, exercising `options.appId` -> `X-LastDB-App`
without `LASTDB_APP` set).
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary  # noqa: E402
from record_runs import require  # noqa: E402
import v1_records as v1  # noqa: E402

APP = "tssdkproof"
SCHEMA = f"{APP}/Item"
DENIED_SCHEMA = f"{APP}/Secret"
TYPES = {"id": "String", "state": "String", "n": "Integer"}


def declare_schema(node, name, marked=False):
    sys.path.insert(0, str(_OPS.parent / "release"))
    from stable_place import expand_manifest_schema
    fields = {k: {"type": kind, "description": "TS SDK proof " + k} for k, kind in TYPES.items()}
    if marked:
        fields["state"] = fields["state"] | {"alternate_key": True}
    body = {
        "name": name,
        "schema_type": "Hash",
        "fields": fields,
        "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
    }
    return v1.reply_body(
        node.call("/api/apps/declare-schema", {"app_id": APP, "schema": expand_manifest_schema(body)})
    )


def clean_environment(**extra):
    kept = {k: v for k, v in os.environ.items() if not k.startswith(("LASTDB", "FOLDDB"))}
    return kept | extra


CHILD_APP = "tssdkchild"
CHILD_BIND_PROOF_JS = """\
import assert from 'node:assert/strict';
import http from 'node:http';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const { AppApiError, connect, ownerClient } = await import(
  pathToFileURL(process.env.TS_SDK_ENTRY).href
);
const parentApp = process.env.LASTDB_APP;
const childApp = process.env.TS_SDK_CHILD_APP;
const schema = process.env.TS_SDK_SCHEMA;

assert.equal(parentApp, process.env.TS_SDK_APP_ID);
const parent = await connect({ appId: parentApp });
await parent.write([
  { schema, op: 'create', key: { hash: 'child-k' }, record: { id: 'child-k', state: 'open', n: 7 } },
]);
const bound = await parent.appBind({ app: childApp });
assert.ok(bound.socket.length > 0 && bound.data_dir.length > 0);
console.log('ok: parent.appBind bound child capability socket');

const childAuto = await connect({ appId: childApp, socketPath: bound.socket });
const [autoPage] = await childAuto.read([{ schema, key: { hash: 'child-k' } }]);
assert.ok('records' in autoPage && autoPage.records.length === 1);
console.log('ok: connect({ appId, socketPath: bound.socket }) prefers child appId over LASTDB_APP');

const childSync = ownerClient({ appId: childApp, socketPath: bound.socket });
const [syncPage] = await childSync.read([{ schema, key: { hash: 'child-k' } }]);
assert.ok('records' in syncPage && syncPage.records.length === 1);
console.log('ok: ownerClient({ appId, socketPath: bound.socket }) prefers child appId over LASTDB_APP');

const clearedBound = ownerClient({ appId: 'worker-label', socketPath: bound.socket }).withAppId('');
const [clearedPage] = await clearedBound.read([{ schema, key: { hash: 'child-k' } }]);
assert.ok('records' in clearedPage && clearedPage.records.length === 1);

const savedLastdbApp = process.env.LASTDB_APP;
delete process.env.LASTDB_APP;
try {
  const uninheritedBound = ownerClient({
    appId: '',
    clientId: 'worker-label',
    socketPath: bound.socket,
  });
  const [uninheritedPage] = await uninheritedBound.read([{ schema, key: { hash: 'child-k' } }]);
  assert.ok('records' in uninheritedPage && uninheritedPage.records.length === 1);
} finally {
  process.env.LASTDB_APP = savedLastdbApp;
}
console.log('ok: bound socket omits X-LastDB-App with withAppId("") and uninherited empty appId');

const viaWithApp = parent.withAppId(childApp);
const [withAppPage] = await viaWithApp.read([{ schema, key: { hash: 'child-k' } }]);
assert.ok('records' in withAppPage && withAppPage.records.length === 1);
const unattributed = ownerClient({
  appId: parentApp,
  socketPath: process.env.LASTDB_SOCKET_PATH,
  defaultHeaders: { 'X-LastDB-App': parentApp },
}).withAppId('');
await assert.rejects(
  () => unattributed.read([{ schema, key: { hash: 'child-k' } }]),
  (err) => err.status === 403,
);
const identity = await childAuto.mailbox({ action: 'identity' });
assert.equal(identity.ok, true);
assert.equal(typeof identity.encryption_key, 'string');
console.log('ok: withAppId overrides/clears LASTDB_APP and defaultHeaders X-LastDB-App, and mailbox returns ok');

const spySocket = join(process.env.TS_SDK_SCRATCH_DIR, 'spy.sock');
let observedPid = '';
const spyServer = http.createServer((req, res) => {
  if (req.url === '/v1/x/app_bind') {
    observedPid = String(req.headers['x-lastdb-consumer-pid'] ?? '');
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ socket: '/tmp/spy-bound', data_dir: '/tmp/spy-data' }));
    return;
  }
  res.writeHead(413, { 'Content-Type': 'text/plain' });
  res.end('  request body exceeds 8388608 bytes  \\n');
});
await new Promise((resolve) => spyServer.listen(spySocket, resolve));
try {
  const spyClient = ownerClient({ appId: childApp, socketPath: spySocket });
  await spyClient.appBind({ app: childApp });
  assert.equal(observedPid, String(process.pid));
  await assert.rejects(
    () => spyClient.read([{ schema, key: { hash: 'child-k' } }]),
    (err) =>
      err instanceof AppApiError &&
      err.status === 413 &&
      err.message === 'request body exceeds 8388608 bytes',
  );
} finally {
  await new Promise((resolve) => spyServer.close(resolve));
}
console.log('ok: appBind sends X-LastDB-Consumer-Pid and non-200 plain-text UDS errors preserve body text');
"""


def register_app(node, root, app, read, write, extensions):
    data = (root.resolve() / "apps" / app / "data").resolve()
    data.mkdir(parents=True, exist_ok=True)
    grant = v1.reply_body(
        node.call(
            "/api/apps/register",
            {
                "app": app,
                "access": {"read": read, "write": write, "extensions": extensions},
                "data": str(data),
            },
        )
    )
    require(grant.get("app") == app, f"unexpected app grant reply: {grant!r}")


def run_node_script(argv, env, label):
    result = subprocess.run(
        argv,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    print(result.stdout, end="", flush=True)
    print(result.stderr, end="", file=sys.stderr, flush=True)
    require(result.returncode == 0, f"{label} exited {result.returncode}")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--sdk", required=True, type=Path)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    sdk_entry = (args.sdk / "dist" / "index.js").resolve()
    require(sdk_entry.is_file(), f"built TypeScript SDK not found at {sdk_entry}")
    (args.output / "node").mkdir(parents=True)
    inline_file = args.output / "thumb.bin"
    inline_file.write_bytes(b"ts-sdk-inline-bytes-v1")

    node = Node(
        Path(args.daemon),
        args.revision,
        args.output / "node",
    )
    try:
        node.start()
        declare_schema(node, "Item", marked=True)
        declare_schema(node, "Secret", marked=False)
        register_app(node, args.output, APP, [SCHEMA], [SCHEMA], ["app_bind", "changes", "databases", "mailbox"])
        register_app(node, args.output, CHILD_APP, [SCHEMA], [], ["mailbox"])

        app_sock = str(Path(node.socket).with_name("apps.sock"))
        env = clean_environment(
            TS_SDK_ENTRY=str(sdk_entry),
            TS_SDK_OWNER_SOCK=str(node.socket),
            TS_SDK_APP_SOCK=app_sock,
            TS_SDK_APP_ID=APP,
            TS_SDK_SCHEMA=SCHEMA,
            TS_SDK_DENIED_SCHEMA=DENIED_SCHEMA,
            TS_SDK_INLINE_PATH=str(inline_file),
            TS_SDK_SCRATCH_DIR=str(args.output.resolve()),
        )
        stdout1 = run_node_script(["node", str(_OPS / "ts_sdk_proof.mjs")], env, "ts_sdk_proof.mjs")
        stdout2 = run_node_script(
            ["node", "--input-type=module", "-e", CHILD_BIND_PROOF_JS],
            env | {"LASTDB_SOCKET_PATH": app_sock, "LASTDB_APP": APP, "TS_SDK_CHILD_APP": CHILD_APP},
            "child app_bind proof",
        )
        checks = stdout1.count("ok: ") + stdout2.count("ok: ")
        require(checks >= 14, f"expected at least 14 TS SDK checks, got {checks}")
    finally:
        node.close()

    append_step_summary(
        "## The TypeScript app SDK on a real node\n"
        f"Build under test: `{args.revision}`. `@lastdb/app-sdk` passed {checks} live-node checks "
        "(version handshake, create/read/replace/delete, CAS conflict, inline_file round trip, "
        "marked-field read, changes feed, schema_absent, databases.schemas, app-socket "
        "`options.appId` -> `X-LastDB-App` isolation, child `appBind` socket header preference, "
        "`withAppId`, and `mailbox`).\n"
    )
    print("TypeScript SDK live proof passed", flush=True)


if __name__ == "__main__":
    main()
