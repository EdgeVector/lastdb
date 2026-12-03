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
        environment={"EXEMEM_API_URL": "http://127.0.0.1:9"},
    )
    try:
        node.start()
        declare_schema(node, "Item", marked=True)
        declare_schema(node, "Secret", marked=False)
        grant = v1.reply_body(
            node.call(
                "/api/apps/register",
                {
                    "app": APP,
                    "access": {
                        "read": [SCHEMA],
                        "write": [SCHEMA],
                        "extensions": ["changes", "databases"],
                    },
                },
            )
        )
        require(grant.get("app") == APP, f"unexpected app grant reply: {grant!r}")

        env = clean_environment(
            TS_SDK_ENTRY=str(sdk_entry),
            TS_SDK_OWNER_SOCK=str(node.socket),
            TS_SDK_APP_SOCK=str(Path(node.socket).with_name("apps.sock")),
            TS_SDK_APP_ID=APP,
            TS_SDK_SCHEMA=SCHEMA,
            TS_SDK_DENIED_SCHEMA=DENIED_SCHEMA,
            TS_SDK_INLINE_PATH=str(inline_file),
        )
        result = subprocess.run(
            ["node", str(_OPS / "ts_sdk_proof.mjs")],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        print(result.stdout, end="", flush=True)
        print(result.stderr, end="", file=sys.stderr, flush=True)
        require(result.returncode == 0, f"ts_sdk_proof.mjs exited {result.returncode}")
        checks = result.stdout.count("ok: ")
        require(checks >= 10, f"expected at least 10 TS SDK checks, got {checks}")
    finally:
        node.close()

    append_step_summary(
        "## The TypeScript app SDK on a real node\n"
        f"Build under test: `{args.revision}`. `@lastdb/app-sdk` passed {checks} live-node checks "
        "(version handshake, create/read/replace/delete, CAS conflict, inline_file round trip, "
        "marked-field read, changes feed, schema_absent, databases.schemas, and app-socket "
        "`options.appId` -> `X-LastDB-App` isolation).\n"
    )
    print("TypeScript SDK live proof passed", flush=True)


if __name__ == "__main__":
    main()
