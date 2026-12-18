#!/usr/bin/env python3
"""The TypeScript app SDK (`@lastdb/app-sdk`) against a real node.

Starts one fresh daemon with synthetic records and runs `ts_sdk_proof.mjs`
against the built `lastdb_app_sdk/dist/index.js` on both the owner socket and
the granted app socket (`apps.sock`, exercising `options.appId` -> `X-LastDB-App`
without `LASTDB_APP` set).
"""
import argparse
import json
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
TYPES = {"id": "string", "state": "string", "n": "integer"}


def declare_schema(node, name, marked=False):
    schema = v1.contract.declared_schema(
        name, {"primary": {"kind": "hash"}}, TYPES,
        {k: "TS SDK proof " + k for k in TYPES}, {"state": {"alternate_key": True}} if marked else None)
    return v1.reply_body(node.call("/api/apps/declare-schema", {"app_id": APP, "schema": schema}))


def clean_environment(**extra):
    kept = {k: v for k, v in os.environ.items() if not k.startswith(("LASTDB", "FOLDDB"))}
    return kept | extra


CHILD_APP = "tssdkchild"
CHILD_BIND_PROOF_JS = """\
import assert from 'node:assert/strict';
import http from 'node:http';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const { BusyError, ContractMismatchError, LastDbClient, TooLargeError, connectApp } = await import(
  pathToFileURL(process.env.TS_SDK_ENTRY).href
);
const parentApp = process.env.LASTDB_APP;
const childApp = process.env.TS_SDK_CHILD_APP;
const schema = process.env.TS_SDK_SCHEMA;
const readA = (client) => client.read({ reads: [{ kind: 'key', schema, key: { hash: 'child-k' } }] });

assert.equal(parentApp, process.env.TS_SDK_APP_ID);
const parent = connectApp();
assert.equal(parent.appId, parentApp);
await parent.write({
  mutations: [
    { schema, op: 'create', key: { hash: 'child-k' }, record: { id: 'child-k', state: 'open', n: 7 } },
  ],
});
const bound = await parent.appBind({ app: childApp });
assert.ok(bound.socket.length > 0 && bound.data_dir.length > 0);
console.log('ok: parent.appBind bound child capability socket');

const child = connectApp({ appId: childApp, socketPath: bound.socket });
const { results: [childPage] } = await readA(child);
assert.ok('records' in childPage && childPage.records.length === 1);
console.log('ok: connectApp({ appId, socketPath: bound.socket }) prefers child appId over LASTDB_APP');

const clearedBound = new LastDbClient({ appId: 'worker-label', socketPath: bound.socket }).withAppId('');
assert.equal(clearedBound.appId, undefined);
const { results: [clearedPage] } = await readA(clearedBound);
assert.ok('records' in clearedPage && clearedPage.records.length === 1);
const savedLastdbApp = process.env.LASTDB_APP;
delete process.env.LASTDB_APP;
try {
  const uninherited = new LastDbClient({ clientName: 'worker-label', socketPath: bound.socket });
  assert.equal(uninherited.appId, undefined);
  const { results: [uninheritedPage] } = await readA(uninherited);
  assert.ok('records' in uninheritedPage && uninheritedPage.records.length === 1);
} finally {
  process.env.LASTDB_APP = savedLastdbApp;
}
console.log('ok: bound socket reads with withAppId("") and with no LASTDB_APP inherited');

const { results: [withAppPage] } = await readA(parent.withAppId(childApp));
assert.ok('records' in withAppPage && withAppPage.records.length === 1);
await assert.rejects(() => readA(parent.withAppId(null)), (err) => err.status === 403);
const identity = await child.mailboxIdentityAction({ action: 'identity' });
assert.equal(typeof identity.encryption_key, 'string');
console.log('ok: withAppId overrides and clears LASTDB_APP, and mailboxIdentityAction returns the identity');

const spySocket = join(process.env.TS_SDK_SCRATCH_DIR, 'spy.sock');
let observedPid = '';
let versionCalls = 0;
let largeRecord = false;
let retryScenario = false;
let malformedError = false;
let readCalls = [];
const pageFor = (hash) => ({
  ...childPage, records: [{ ...childPage.records[0], key: { hash, range: null } }],
});
const refusal = (wait) => ({
  kind: 'error', error: { code: 'key_filling', message: 'still filling', retryable: true, retry_after_ms: wait },
});
const permanent = { kind: 'error', error: { code: 'invalid_request', message: 'invalid read', retryable: false } };
// Every app socket serves GET /app/version to a registered app.
const version = await child.appVersion();
const spyServer = http.createServer((req, res) => {
  // The SDK sends the versioned path (/app/v<APP_API_VERSION>/...); the spy names the route.
  const route = req.url.replace(/^\\/app\\/v[0-9]+\\//, '/app/');
  if (retryScenario && route === '/app/read') {
    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      readCalls.push({ at: process.hrtime.bigint(), hashes: JSON.parse(body).reads.map(read => read.key.hash) });
      const results = readCalls.length === 1
        ? [pageFor('a'), refusal(0), refusal(40), permanent]
        : [pageFor('b'), pageFor('c')];
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ results }));
    });
    return;
  }
  if (malformedError && route === '/app/version') {
    res.writeHead(413, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ kind: 'error', error: { code: { future: 'bad' }, message: 'malformed', retryable: false } }));
    return;
  }
  if (largeRecord && route === '/app/read') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    const row = { ...childPage.records[0], record: { n: ['__large_id__'] } };
    const page = { ...childPage, records: [row] };
    res.end(JSON.stringify({ results: [page] }).replace('"__large_id__"', '9007199254740993'));
    return;
  }
  if (route === '/app/x/app_bind') {
    observedPid = String(req.headers['x-lastdb-consumer-pid'] ?? '');
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ socket: '/tmp/spy-bound', data_dir: '/tmp/spy-data' }));
    return;
  }
  if (route === '/app/version') {
    versionCalls += 1;
    if (versionCalls <= 2) {
      res.writeHead(503, { 'Content-Type': 'application/json', 'Retry-After': '0' });
      res.end(JSON.stringify({ kind: 'error', error: { code: 'busy', message: 'a busy refusal made by the proof spy', retryable: true, retry_after_ms: 0 } }));
      return;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(version));
    return;
  }
  res.writeHead(413, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ kind: 'error', error: { code: 'too_large', message: 'request body exceeds 8388608 bytes', retryable: false } }));
});
await new Promise((resolve) => spyServer.listen(spySocket, resolve));
try {
  const spyClient = new LastDbClient({ appId: childApp, socketPath: spySocket });
  await spyClient.appBind({ app: childApp });
  assert.equal(observedPid, String(process.pid));
  await assert.rejects(
    () => readA(spyClient),
    (err) =>
      err instanceof TooLargeError &&
      err.status === 413 &&
      err.code === 'too_large' &&
      err.error.message === 'request body exceeds 8388608 bytes',
  );
  assert.deepEqual(await spyClient.appVersion(), version);
  assert.equal(versionCalls, 3);
  versionCalls = 0;
  await assert.rejects(
    () => spyClient.appVersion({ retry: { attempts: 2, firstDelayMs: 1, maxWaitMs: 1000 } }),
    (err) => err instanceof BusyError && err.retryable,
  );
  assert.equal(versionCalls, 2);
  if (process.env.TS_SDK_CHECK_RETRIES === '1') {
    const reads = ['a', 'b', 'c', 'd'].map(hash => ({ kind: 'key', schema, key: { hash } }));
    retryScenario = true;
    const capped = await spyClient.read({ reads }, { retry: { attempts: 3, firstDelayMs: 1, maxWaitMs: 5 } });
    assert.equal(readCalls.length, 1);
    assert.deepEqual(capped.results, [pageFor('a'), refusal(0), refusal(40), permanent]);
    readCalls = [];
    const retried = await spyClient.read({ reads }, { retry: { attempts: 3, firstDelayMs: 1, maxWaitMs: 200 } });
    assert.deepEqual(readCalls.map(call => call.hashes), [['a', 'b', 'c', 'd'], ['b', 'c']]);
    assert.ok(readCalls[1].at - readCalls[0].at >= 35_000_000n);
    assert.deepEqual(retried.results, [pageFor('a'), pageFor('b'), pageFor('c'), permanent]);
    retryScenario = false;
    malformedError = true;
    await assert.rejects(() => spyClient.appVersion(),
      err => err instanceof ContractMismatchError && err.status === 413);
    malformedError = false;
    console.log('ok: batch retries honor wait budgets and preserve completed slots, and malformed codes are refused');
  }
  if (typeof spyClient.update === 'function') {
    largeRecord = true;
    await assert.rejects(() => readA(spyClient),
      err => err instanceof ContractMismatchError && err.status === 200 && err.message.includes('n[0]'));
  }
} finally {
  await new Promise((resolve) => spyServer.close(resolve));
}
console.log('ok: appBind sends X-LastDB-Consumer-Pid, a 413 maps to TooLargeError, busy is sent again after Retry-After');
"""


def register_app(node, root, app, read, write, extensions):
    data = (root.resolve() / "apps" / app / "data").resolve()
    data.mkdir(parents=True, exist_ok=True)
    grant = v1.reply_body(
        node.call(
            "/api/apps/register",
            {"app_api_version": v1.contract.APP_API_VERSION,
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
        sdk_version = json.loads((args.sdk / "package.json").read_text(encoding="utf-8"))["version"]
        env["TS_SDK_CHECK_RETRIES"] = "1" if tuple(map(int, sdk_version.split("."))) >= (7, 11, 0) else "0"
        stdout1 = run_node_script(["node", str(_OPS / "ts_sdk_proof.mjs")], env, "ts_sdk_proof.mjs")
        stdout2 = run_node_script(
            ["node", "--input-type=module", "-e", CHILD_BIND_PROOF_JS],
            env | {"LASTDB_SOCKET_PATH": app_sock, "LASTDB_APP": APP, "TS_SDK_CHILD_APP": CHILD_APP},
            "child app_bind proof",
        )
        checks = stdout1.count("ok: ") + stdout2.count("ok: ")
        require(checks >= 16, f"expected at least 16 TS SDK checks, got {checks}")
    finally:
        node.close()

    append_step_summary(
        "## The TypeScript app SDK on a real node\n"
        f"Build under test: `{args.revision}`. `@lastdb/app-sdk` passed {checks} live-node checks "
        "(version handshake, create/read/replace/delete, the typed conflict, inline_file round trip, "
        "marked-field read, a read list split over its limit, changes feed, schema_absent, the schemas action, "
        "app-socket `options.appId` -> `X-LastDB-App` isolation, child `appBind` socket header preference, "
        "`withAppId`, the mailbox identity action, and the retry of a busy refusal).\n"
    )
    print("TypeScript SDK live proof passed", flush=True)


if __name__ == "__main__":
    main()
