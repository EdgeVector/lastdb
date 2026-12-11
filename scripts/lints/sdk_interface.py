#!/usr/bin/env python3
"""Check each app SDK against the interface file, in both directions.

The interface file is `contracts/snapshots/lastdb-app-api.openapi.json`. A call is an APP call
when the app socket serves it: a path of that file, which is generated from the `ROUTES` table of
`contracts/lastdb_api`. Every `/api/*` route and `/health` is an OWNER call; the SDKs take
those from the generated contract bindings. This check covers the app calls.

The calls are `read`, `write`, `changes`, and `databases.<action>` for each action of
the `databases` extension (the `action` constants of `DatabasesRequest.oneOf`).

Each SDK holds one table between the lines `sdk-calls:begin` and `sdk-calls:end`. A row
names one call and the SDK function that makes it, as two quoted strings on one line.
The check fails when:

  * a call of the interface file has no row (a call without a function);
  * a row names a call the interface file no longer has (a function for a dead call);
  * a row names a function that the SDK source does not define;
  * the SDK source names a `/v1/` path that the interface file does not have;
  * a request or reply type of an app route, or a `DatabasesRequest` member type, is not
    exported by the TypeScript SDK (`contract.generated.ts`, re-exported by `index.ts`) or
    by the Rust SDK (a `pub use lastdb_api::...` of `lastdb_app_client/src/lib.rs`);
  * the SDKs differ in version (`package.json` and `lastdb_app_client/Cargo.toml`),
    or app scaffold pins differ from each other or run ahead of the workspace SDK version.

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


TS_CONTRACT = "lastdb_app_sdk/src/contract.generated.ts"
TS_ENTRY = "lastdb_app_sdk/src/index.ts"
RUST_ENTRY = "lastdb_app_client/src/lib.rs"
EXTRA_TYPES = ("AppBindExtensionRequest", "AppBindExtensionReply")


def ref_name(schema):
    ref = (schema or {}).get("$ref", "")
    return ref.rsplit("/", 1)[-1] if ref else None


def required_types():
    """The request and reply types of every app route, and each `DatabasesRequest` member."""
    spec = json.loads((ROOT / APP_API).read_text())
    names = set(EXTRA_TYPES)
    for item in spec["paths"].values():
        for operation in item.values():
            body = operation.get("requestBody", {}).get("content", {}).get("application/json", {})
            names.add(ref_name(body.get("schema")))
            for response in operation.get("responses", {}).values():
                content = response.get("content", {}).get("application/json", {})
                names.add(ref_name(content.get("schema")))
    names.update(ref_name(member) for member in spec["components"]["schemas"]["DatabasesRequest"]["oneOf"])
    names.discard(None)
    # The error envelope is every route's error reply, not an SDK call type.
    names.discard("ErrorEnvelope")
    return sorted(names)


def typescript_exports(sdk, calls):
    """`contract.generated.ts` exports each type, and `index.ts` re-exports that file."""
    errors = []
    entry = (ROOT / TS_ENTRY).read_text()
    if not re.search(r"""^export \* from ['"]\./contract\.generated\.js['"];""", entry, re.M):
        errors.append(f"{sdk['name']}: {TS_ENTRY} does not re-export ./contract.generated.js")
    generated = (ROOT / TS_CONTRACT).read_text()
    for name in required_types():
        if not re.search(rf"^export (?:interface|type|const|enum|class) {name}\b", generated, re.M):
            errors.append(f"{sdk['name']}: {TS_CONTRACT} does not export the type {name}")
    return errors


def rust_exports(sdk, calls):
    """`lastdb_app_client` re-exports each contract type with `pub use lastdb_api::...`."""
    text = (ROOT / RUST_ENTRY).read_text()
    exported = set()
    for block in re.findall(r"pub use lastdb_api::\{(.*?)\};", text, re.S):
        exported.update(re.findall(r"\b([A-Za-z_][A-Za-z0-9_]*)\b", block))
    exported.update(re.findall(r"pub use lastdb_api::([A-Za-z_][A-Za-z0-9_]*);", text))
    return [f"{sdk['name']}: {RUST_ENTRY} does not re-export the contract type {name}"
            for name in required_types() if name not in exported]


SDKS = [
    {
        "name": "TypeScript",
        "table": "lastdb_app_sdk/src/interface.ts",
        "source": ["lastdb_app_sdk/src/client.ts"],
        "class": r"class {owner}\b",
        "method": r"^\s+(?:async\s+)?{method}\s*[<(]",
        "sources": ("lastdb_app_sdk/src", "*.ts"),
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
            "lastdb_app_client/src/mailbox.rs",
        ],
        "class": r"impl {owner}\b",
        "method": r"^\s+(?:pub\s+)?fn {method}\s*[<(]",
        "sources": ("lastdb_app_client/src", "*.rs"),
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
    src_dir, pattern = sdk["sources"]
    for path in sorted((ROOT / src_dir).rglob(pattern)):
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


SEMVER = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")


def _parse_semver(version):
    match = SEMVER.match(version)
    if match is None:
        return None
    return tuple(int(part) for part in match.groups())


def version_errors():
    """Workspace SDKs share one SemVer; app scaffolds share one pin <= the SDK version."""
    sdk_versions = {}
    for sdk in SDKS:
        path, pattern = sdk["version"]
        match = re.search(pattern, (ROOT / path).read_text(), re.M)
        if match is None:
            raise SystemExit(f"sdk-interface: {path} has no version")
        sdk_versions[sdk["name"]] = match[1]

    scaffold_versions = {}
    for label, path, pattern in SCAFFOLD_VERSIONS:
        match = re.search(pattern, (ROOT / path).read_text(), re.M)
        if match is None:
            raise SystemExit(f"sdk-interface: {path} has no SDK version pin")
        scaffold_versions[label] = match[1]

    errors = []
    parsed_sdks = {}
    for name, version in sdk_versions.items():
        parsed = _parse_semver(version)
        if parsed is None:
            errors.append(f"SDK {name} version {version!r} is not a SemVer MAJOR.MINOR.PATCH string")
        else:
            parsed_sdks[name] = parsed
    parsed_scaffolds = {}
    for label, version in scaffold_versions.items():
        parsed = _parse_semver(version)
        if parsed is None:
            errors.append(
                f"scaffold {label} SDK pin {version!r} is not a SemVer MAJOR.MINOR.PATCH string"
            )
        else:
            parsed_scaffolds[label] = parsed

    if len(set(sdk_versions.values())) > 1:
        errors.append(
            "SDK versions differ across packages: "
            + ", ".join(f"{name} {version}" for name, version in sdk_versions.items())
        )
    if len(set(scaffold_versions.values())) > 1:
        errors.append(
            "SDK scaffold version pins differ: "
            + ", ".join(f"{label} {version}" for label, version in scaffold_versions.items())
        )
    if not errors and parsed_sdks and parsed_scaffolds:
        sdk_ver = next(iter(sdk_versions.values()))
        scaffold_ver = next(iter(scaffold_versions.values()))
        if next(iter(parsed_scaffolds.values())) > next(iter(parsed_sdks.values())):
            errors.append(
                f"app scaffold SDK version pin ({scaffold_ver}) is ahead of workspace SDKs ({sdk_ver})"
            )
    return errors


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
