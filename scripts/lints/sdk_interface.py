#!/usr/bin/env python3
"""Check each app SDK against the interface file, in both directions.

The interface file is `contracts/snapshots/lastdb-app-api.openapi.json`. A call is an APP call
when the app socket serves it: a path of that file. `api_surface.py` keeps the file equal to the
node's `/v1/*` routes and `/v1/x/<extension>` extensions. Every `/api/*` route and
`/health` is an OWNER call; an SDK names the few it uses in `LASTDB_API_ROUTES`, and
`api_surface.py --check` already fails when one is not served. This check covers the
other half, the app calls.

The calls are `read`, `write`, `changes`, and `databases.<action>` for each action of
the `databases` extension (the `action` constants of `DatabasesRequest.oneOf`).

Each SDK holds one table between the lines `sdk-calls:begin` and `sdk-calls:end`. A row
names one call and the SDK function that makes it, as two quoted strings on one line.
The check fails when:

  * a call of the interface file has no row (a call without a function);
  * a row names a call the interface file no longer has (a function for a dead call);
  * a row names a function that the SDK source does not define;
  * the SDK source names a `/v1/` path that the interface file does not have;
  * a `DatabasesRequest` member type is not exported by the TypeScript or Rust SDK;
  * the SDKs differ in version (`package.json` and `lastdb_app_client/Cargo.toml`).

A pull request that adds or removes a call therefore fails until each SDK table, and
the function it names, change with it. Another SDK plugs in by adding one entry to
`SDKS`: TypeScript (lastdb_app_sdk) and Rust (lastdb_app_client). No third-party packages.
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
APP_API = "contracts/snapshots/lastdb-app-api.openapi.json"
EXTENSION_PREFIX = "/v1/x/"
BEGIN, END = "sdk-calls:begin", "sdk-calls:end"
ROW = re.compile(r"""^\s*\(?\s*['"]([a-z_.]+)['"]\s*[:,]\s*['"]([A-Za-z_]+(?:\.|::)[A-Za-z_]+)['"]""")


def _check_exports(sdk, entry_path):
    """Every request type of the databases actions is exported by the package entrypoint."""
    entrypoint = (ROOT / entry_path).read_text()
    spec = json.loads((ROOT / APP_API).read_text())
    errors = []
    for member in spec["components"]["schemas"]["DatabasesRequest"]["oneOf"]:
        name = member["$ref"].rsplit("/", 1)[-1]
        if not re.search(rf"\b{name}\b", entrypoint):
            errors.append(f"{sdk['name']}: {entry_path} does not export the request type {name}")
    return errors


def typescript_exports(sdk, calls):
    return _check_exports(sdk, "lastdb_app_sdk/src/index.ts")


def rust_exports(sdk, calls):
    return _check_exports(sdk, "lastdb_app_client/src/lib.rs")


SDKS = [
    {
        "name": "TypeScript",
        "table": "lastdb_app_sdk/src/interface.ts",
        "source": ["lastdb_app_sdk/src/client.ts"],
        "class": r"class {owner}\b",
        "method": r"^\s+(?:async\s+)?{method}\s*[<(]",
        "sources": "lastdb_app_sdk/src/*.ts",
        "route": r"'(/v1/[A-Za-z0-9_/-]*)'",
        "version": ("lastdb_app_sdk/package.json", r'^\s*"version":\s*"([^"]+)"'),
        "extra": typescript_exports,
    },
    {
        "name": "Rust",
        "table": "lastdb_app_client/src/interface.rs",
        "source": [
            "lastdb_app_client/src/client.rs",
            "lastdb_app_client/src/databases.rs",
        ],
        "class": r"impl {owner}\b",
        "method": r"^\s+(?:pub\s+)?fn {method}\s*[<(]",
        "sources": "lastdb_app_client/src/*.rs",
        "route": r'"(/v1/[A-Za-z0-9_/-]*)"',
        "version": ("lastdb_app_client/Cargo.toml", r'^version\s*=\s*"([^"]+)"'),
        "extra": rust_exports,
    },
]


def interface_calls():
    """The app calls of the interface file: operationId, or `databases.<action>`."""
    spec = json.loads((ROOT / APP_API).read_text())
    calls = set()
    for path, item in spec["paths"].items():
        for operation in item.values():
            name = operation["operationId"]
            if name == "databases":
                members = spec["components"]["schemas"]["DatabasesRequest"]["oneOf"]
                for member in members:
                    schema = spec["components"]["schemas"][member["$ref"].rsplit("/", 1)[-1]]
                    calls.add(f"databases.{schema['properties']['action']['const']}")
            else:
                calls.add(name)
    return calls


def table_rows(sdk):
    text = (ROOT / sdk["table"]).read_text()
    start, end = text.find(BEGIN), text.find(END)
    if start < 0 or end < start:
        raise SystemExit(f"sdk-interface: {sdk['table']} has no `{BEGIN}` ... `{END}` table")
    rows = {}
    for line in text[start:end].splitlines()[1:]:
        found = ROW.match(line)
        if found:
            rows[found[1]] = found[2]
    return rows


def defined(sdk, symbol):
    owner, method = re.split(r"\.|::", symbol)
    source = "".join((ROOT / path).read_text() for path in sdk["source"])
    if not re.search(sdk["class"].format(owner=owner), source):
        return False
    return re.search(sdk["method"].format(method=method), source, re.M) is not None


def check(sdk, calls):
    rows = table_rows(sdk)
    name, table = sdk["name"], sdk["table"]
    errors = [f"{name}: the call {call} has no function; add the function and a row to {table}"
              for call in sorted(calls - rows.keys())]
    errors += [f"{name}: {table} names the call {call}, which {APP_API} no longer has; remove the row and its function"
               for call in sorted(rows.keys() - calls)]
    errors += [f"{name}: {table} names {symbol} for {call}, but the SDK source does not define it"
               for call, symbol in sorted(rows.items()) if call in calls and not defined(sdk, symbol)]
    errors += dead_paths(sdk)
    return errors + sdk["extra"](sdk, calls)


def dead_paths(sdk):
    """No hand-written source of the SDK names a `/v1/` path the interface file lacks."""
    served = set(json.loads((ROOT / APP_API).read_text())["paths"])
    errors = []
    for path in sorted(ROOT.glob(sdk["sources"])):
        if ".generated." in path.name:
            continue
        for route in sorted(set(re.findall(sdk["route"], path.read_text())) - served):
            errors.append(f"{sdk['name']}: {path.relative_to(ROOT)} names {route}, which {APP_API} does not have")
    return errors


SCAFFOLD_VERSIONS = [
    ("dev scaffold", "scripts/dev/scaffold.py", r'^STARTER_SDK_VERSION\s*=\s*"([^"]+)"'),
    (
        "app new scaffold",
        "lastdb_node/src/bin/lastdb/app_cmds/advisor/new_app.rs",
        r'^const SDK_VERSION:\s*&str\s*=\s*"([^"]+)";',
    ),
]


def version_errors():
    """The SDKs and app scaffolds carry one version number."""
    found = {}
    for sdk in SDKS:
        path, pattern = sdk["version"]
        match = re.search(pattern, (ROOT / path).read_text(), re.M)
        if match is None:
            raise SystemExit(f"sdk-interface: {path} has no version")
        found[sdk["name"]] = match[1]
    for label, path, pattern in SCAFFOLD_VERSIONS:
        match = re.search(pattern, (ROOT / path).read_text(), re.M)
        if match is None:
            raise SystemExit(f"sdk-interface: {path} has no SDK version pin")
        found[label] = match[1]
    if len(set(found.values())) > 1:
        return [
            "SDK versions differ across packages and scaffolds: "
            + ", ".join(f"{name} {version}" for name, version in found.items())
        ]
    return []


def main():
    calls = interface_calls()
    errors = version_errors()
    for sdk in SDKS:
        errors += check(sdk, calls)
    if errors:
        for error in errors:
            print(f"sdk-interface: FAIL {error}", file=sys.stderr)
        return 1
    print(f"sdk-interface: OK {len(calls)} app API calls, {len(SDKS)} SDK table(s): "
          + ", ".join(sdk["name"] for sdk in SDKS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
