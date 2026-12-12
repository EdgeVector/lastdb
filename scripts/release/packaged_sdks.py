#!/usr/bin/env python3
"""Run the packaged SDKs on the packaged daemon of one owned, generated, offline home.

`npm pack` of `@lastdb/app-sdk` and `cargo package` of `openapi_emit`, `lastdb_api` and
`lastdb_app_client`, each used by a tiny consumer built from the packaged artifacts alone, which
registers nothing itself but writes one record and reads it back as a registered app.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

from nightly_package import digest, write_json
from nightly_probe import REPO, OwnedNode, unpack

from harness import poll_until  # noqa: E402  (nightly_probe puts scripts/ on sys.path)
import v1_records as v1  # noqa: E402

SDK_APP = "packagedsdk"
SDK_FIELDS = {"id": "String", "text": "String"}


TS_CONSUMER = """\
import { connect } from '@lastdb/app-sdk';

const schema: string = process.env.SDK_SCHEMA ?? '';
const db = connect();
const version = await db.checkVersion();
const written = await db.write({
  mutations: [{ schema, op: 'create', key: { hash: 'ts' }, record: { id: 'ts', text: 'from the npm package' } }],
});
if (written.status !== 'applied') throw new Error(`the write is ${written.status}`);
const { results: [page] } = await db.read({ reads: [{ schema, key: { hash: 'ts' } }] });
if (page === undefined || !('records' in page) || page.records[0]?.record['text'] !== 'from the npm package') {
  throw new Error(`the read answered ${JSON.stringify(page)}`);
}
console.log(`ok: the npm package wrote and read a record on build ${version.build}`);
"""

RUST_CONSUMER = """\
use lastdb_app_client::lastdb_api::write::OpCreate;
use lastdb_app_client::lastdb_api::{FieldValues, KeyInput, ReadByKey, SchemaName, WriteCreate};
use lastdb_app_client::{
    CallOptions, Client, ReadItem, ReadRequest, ReadResult, WriteItem, WriteReply, WriteRequest,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = SchemaName(std::env::var("SDK_SCHEMA")?);
    let key = KeyInput { hash: "rust".into(), range: None };
    let client = Client::connect("packaged-sdk-rust")?;
    let version = client.check_version()?;
    let record = FieldValues(serde_json::from_str(r#"{"id":"rust","text":"from the crates"}"#)?);
    let create = WriteCreate {
        database: None,
        schema: schema.clone(),
        op: OpCreate,
        key: key.clone(),
        record,
        file: None,
        inline_file: None,
    };
    let written = client.write(
        &WriteRequest { mutations: vec![WriteItem::Create(create)] },
        &CallOptions::NONE,
    )?;
    if !matches!(written, WriteReply::Applied(_)) {
        return Err("the write became a proposal".into());
    }
    let read = ReadItem::ByKey(ReadByKey {
        database: None,
        schema,
        key,
        via: None,
        limit: None,
        cursor: None,
        keys_only: None,
        file: None,
        file_dir: None,
    });
    let reply = client.read(&ReadRequest { reads: vec![read] }, &CallOptions::NONE)?;
    let found = match reply.results.first() {
        Some(ReadResult::Records(page)) => page.records.first().map(|r| r.record.0["text"].clone()),
        _ => None,
    };
    if found != Some(serde_json::json!("from the crates")) {
        return Err(format!("the read answered {:?}", reply.results).into());
    }
    println!("ok: the crates wrote and read a record on build {}", version.build);
    Ok(())
}
"""


def _run(argv, cwd, log, env=None, timeout=900):
    """Run one packaging or consumer step; its output goes to the proof log."""
    with log.open("a") as out:
        out.write(f"$ {' '.join(map(str, argv))}\n")
        out.flush()
        done = subprocess.run([str(a) for a in argv], cwd=cwd, env=env, stdout=out, stderr=out,
                              stdin=subprocess.DEVNULL, timeout=timeout, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"{argv[0]} {argv[1] if len(argv) > 1 else ''} failed (exit {done.returncode}); see {log}")


def _unpack_crate(crate, into):
    with tarfile.open(crate) as archive:
        archive.extractall(into, filter="data")
    return into / crate.name.removesuffix(".crate")


def packaged_sdks(node, work, log):
    """Pack both SDKs, build one consumer of each from the packages alone, and run both against
    the candidate daemon as a registered app. Returns the check names."""
    sdk = REPO / "lastdb_app_sdk"
    _run(["npm", "ci", "--no-audit", "--no-fund"], sdk, log)
    # `build` generates the client from the OpenAPI snapshots first (`npm run generate`).
    _run(["npm", "run", "build"], sdk, log)
    _run(["npm", "pack", "--ignore-scripts", "--pack-destination", work], sdk, log)
    tarballs = sorted(work.glob("lastdb-app-sdk-*.tgz"))
    if len(tarballs) != 1:
        raise RuntimeError(f"npm pack made {len(tarballs)} tarballs")

    target = work / "cargo-target"
    # One invocation packages openapi_emit, then lastdb_api (schema feature), then
    # lastdb_app_client, which depends on lastdb_api by version: cargo resolves those versions
    # to the packages it just made, not to crates.io. The consumer build below compiles the
    # packages, so the packaging itself skips verification. The client crate's build.rs
    # generates the client from the snapshot copy in lastdb_app_client/contract/; the copy is
    # ignored by Git, which Cargo counts as a change, hence --allow-dirty.
    _run([REPO / "scripts" / "release" / "sdk_contract_copy.sh"], REPO, log)
    _run(["cargo", "package", "-p", "openapi_emit", "-p", "lastdb_api", "-p", "lastdb_app_client",
          "--no-verify", "--allow-dirty", "--target-dir", target], REPO, log)
    packages = target / "package"
    crates = work / "crates"
    crates.mkdir()
    emit = _unpack_crate(next(packages.glob("openapi_emit-*.crate")), crates)
    api = _unpack_crate(next(packages.glob("lastdb_api-*.crate")), crates)
    client = _unpack_crate(next(packages.glob("lastdb_app_client-*.crate")), crates)

    ts = work / "ts-consumer"
    ts.mkdir()
    write_json(ts / "package.json", {"name": "packaged-sdk-consumer", "private": True, "type": "module",
                                     "dependencies": {"@lastdb/app-sdk": f"file:{tarballs[0]}"}})
    write_json(ts / "tsconfig.json", {"compilerOptions": {
        "target": "ES2022", "module": "NodeNext", "moduleResolution": "NodeNext", "strict": True,
        "noEmit": True, "allowImportingTsExtensions": True, "types": ["node"],
        "typeRoots": [str(sdk / "node_modules" / "@types")]}, "files": ["consumer.ts"]})
    (ts / "consumer.ts").write_text(TS_CONSUMER)
    _run(["npm", "install", "--no-audit", "--no-fund"], ts, log)
    _run([sdk / "node_modules" / ".bin" / "tsc", "-p", "tsconfig.json"], ts, log)

    rust = work / "rust-consumer"
    (rust / "src").mkdir(parents=True)
    (rust / "Cargo.toml").write_text(
        '[package]\nname = "packaged-sdk-consumer"\nversion = "0.0.0"\nedition = "2021"\npublish = false\n\n'
        f'[dependencies]\nlastdb_app_client = {{ path = {json.dumps(str(client))} }}\nserde_json = "1"\n\n'
        f'[patch.crates-io]\nlastdb_api = {{ path = {json.dumps(str(api))} }}\n'
        f'openapi_emit = {{ path = {json.dumps(str(emit))} }}\n\n[workspace]\n')
    (rust / "src" / "main.rs").write_text(RUST_CONSUMER)
    _run(["cargo", "build", "--quiet", "--target-dir", target], rust, log)

    node.start()
    node.call("/api/apps/declare-schema", {"app_id": SDK_APP, "schema": v1.contract.declared_schema(
        "Item", "Hash", {"primary": {"kind": "hash"}}, SDK_FIELDS,
        {field: f"packaged SDK check {field}" for field in SDK_FIELDS})})
    # The node takes only a folder named `<app>/data` outside its home as an app's data folder.
    data = work / "app-data" / SDK_APP / "data"
    data.mkdir(parents=True)
    schema = f"{SDK_APP}/Item"
    node.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION, "app": SDK_APP,
                                     "access": {"read": [schema], "write": [schema], "extensions": []},
                                     "data": str(data)})
    # Unbound apps.sock does not serve GET /api/version (Owner-only on the shared socket).
    # A per-app capability socket from /api/apps/bind does, which is what checkVersion needs.
    bound = node.call("/api/apps/bind", {"app": SDK_APP})
    app_socket = Path(bound["socket"])
    poll_until(30, lambda: app_socket.exists() or None, interval=0.05,
               timeout_error="The candidate daemon bound no app capability socket")
    env = node.environment | {"LASTDB_SOCKET_PATH": str(app_socket), "LASTDB_APP": SDK_APP,
                              "SDK_SCHEMA": schema, "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    _run(["node", "--experimental-strip-types", "consumer.ts"], ts, log, env=env, timeout=120)
    _run([target / "debug" / "packaged-sdk-consumer"], rust, log, env=env, timeout=120)
    found = v1.flat_records(v1.read_items(node, [v1.point(schema, {"hash": h}) for h in ("ts", "rust")]))
    if sorted(r["record"]["text"] for r in found) != ["from the crates", "from the npm package"]:
        raise RuntimeError(f"The candidate daemon holds {found!r} after the packaged SDK consumers")
    node.stop()
    return ("npm_pack", "cargo_package", "ts_consumer", "rust_consumer", "records_on_node")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("bundle", "manifest", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--source", required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    if (args.output / "packaged-sdks.json").exists() or args.manifest.stat().st_size > 1024 * 1024:
        raise ValueError("Use a fresh proof directory and a bounded bundle manifest")
    manifest = json.loads(args.manifest.read_text())
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), args.output, args.version)
    try:
        unpack(args.bundle, manifest, node.binaries, args.version, args.source)
        work = Path(tempfile.mkdtemp(prefix="ldb-sdk-", dir=os.environ.get("RUNNER_TEMP", "/tmp")))
        try:
            checks = packaged_sdks(node, work, args.output / "packaged-sdks.log")
        finally:
            shutil.rmtree(work, ignore_errors=True)
    finally:
        node.close()
    write_json(args.output / "packaged-sdks.json", {
        "schema": "lastdb.packaged_sdks.v1", "complete": True, "target": manifest["target"],
        "source_git_oid": args.source, "version": args.version, "bundle_sha256": digest(args.bundle),
        "checks": {name: True for name in checks},
    })
    print("The packaged TypeScript and Rust SDKs wrote and read a record on the candidate daemon")


if __name__ == "__main__":
    main()
