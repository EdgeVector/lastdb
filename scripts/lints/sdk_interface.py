#!/usr/bin/env python3
"""Check that both app SDKs are the generated clients and speak one version.

Both SDKs are generated from the OpenAPI snapshots (scripts/ci/ts_sdk_gen.py and
scripts/ci/rust_sdk_gen.py, through scripts/ci/sdk_model.py). The check fails when:

  * a source file of an SDK is neither generated nor one of the allowed hand-written files
    (the transport and the entry file);
  * a generated client lacks a method of the model, or defines a public method the model does
    not name (the TypeScript client is `class LastDbClient`, the Rust client `impl Client`);
  * the SDKs differ in version (`package.json` and `lastdb_app_client/Cargo.toml`), or the app
    scaffold pins differ from each other or run ahead of the workspace SDK version.

Whether the generated files are current is the `--check` of each generator.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "ci"))
import sdk_model  # noqa: E402

# Client methods that are not routes: version checks and builders.
TS_HELPERS = {"constructor", "withAppId", "checkVersion"}
RUST_HELPERS = {"connect", "at", "with_app_id", "with_timeout", "with_retry", "socket", "app_id",
                "check_version"}

SDKS = [
    {
        "name": "TypeScript",
        "dir": "lastdb_app_sdk/src",
        "glob": "*.ts",
        "hand": {"transport.ts", "index.ts"},
        "client": "lastdb_app_sdk/src/client.generated.ts",
        "block": r"^export class LastDbClient\b.*?^}",
        "method": r"^  (?!private\b)(?:async\s+)?([A-Za-z_]\w*)\s*[<(]",
        "helpers": TS_HELPERS,
        "index": 0,
        "version": ("lastdb_app_sdk/package.json", r'^\s*"version":\s*"([^"]+)"'),
    },
    {
        "name": "Rust",
        "dir": "lastdb_app_client/src",
        "glob": "*.rs",
        "hand": {"http.rs", "lib.rs"},
        "client": "lastdb_app_client/src/generated.rs",
        "block": r"^impl Client \{.*?^}",
        "method": r"^    pub fn ([a-z_]\w*)\s*[<(]",
        "helpers": RUST_HELPERS,
        "index": 1,
        "version": ("lastdb_app_client/Cargo.toml", r'^version\s*=\s*"([^"]+)"'),
    },
]


def check(sdk, wanted):
    errors = []
    for path in sorted((ROOT / sdk["dir"]).glob(sdk["glob"])):
        if path.name not in sdk["hand"] and ".generated." not in path.name and path.name != "generated.rs":
            errors.append(f"{sdk['name']}: {path.relative_to(ROOT)} is hand-written; only "
                          + ", ".join(sorted(sdk["hand"])) + " may be")
    client = ROOT / sdk["client"]
    if not client.is_file():
        return errors + [f"{sdk['name']}: {sdk['client']} is missing"]
    block = re.search(sdk["block"], client.read_text(), re.M | re.S)
    if block is None:
        return errors + [f"{sdk['name']}: {sdk['client']} has no client class"]
    defined = set(re.findall(sdk["method"], block[0], re.M))
    names = {pair[sdk["index"]] for pair in wanted}
    for name in sorted(names - defined):
        errors.append(f"{sdk['name']}: the client has no method {name}")
    for name in sorted(defined - names - sdk["helpers"]):
        errors.append(f"{sdk['name']}: the client method {name} is not a route of the contract")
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
    model = sdk_model.build(*sdk_model.load())
    wanted = sdk_model.method_names(model)
    errors = version_errors()
    for sdk in SDKS:
        errors += check(sdk, wanted)
    if errors:
        for error in errors:
            print(f"sdk-interface: FAIL {error}", file=sys.stderr)
        return 1
    print(f"sdk-interface: OK {len(wanted)} methods in {len(SDKS)} SDKs: "
          + ", ".join(sdk["name"] for sdk in SDKS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
