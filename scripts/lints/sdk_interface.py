#!/usr/bin/env python3
"""Check that both app SDKs are generated clients with one method set and speak one version.

Neither generated client is committed: `npm run generate` (scripts/ci/ts_sdk_gen.py) writes the
TypeScript client and `lastdb_app_client/build.rs` generates the Rust client at build time.
Both derive their methods from the two OpenAPI snapshots through the same model
(scripts/ci/sdk_model.py and its Rust port in lastdb_app_client/build/). The check fails when:

  * a committed source file of an SDK is not one of its allowed hand-written files (the
    transport and the entry file);
  * the model gives two methods one name, or a TypeScript method and a Rust method differ in
    name by more than case (`databasesCreateAction` / `databases_create_action`);
  * the SDKs differ in version (`package.json` and `lastdb_app_client/Cargo.toml`), or the app
    scaffold pins differ from each other or run ahead of the workspace SDK version.
"""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "ci"))
import sdk_model  # noqa: E402
from contract_versions import CLIENT_TOML, NPM_PACKAGE, package_version  # noqa: E402

SDKS = [
    {
        "name": "TypeScript",
        "dir": "lastdb_app_sdk/src",
        "hand": {"transport.ts", "index.ts"},
        "version": NPM_PACKAGE,
    },
    {
        "name": "Rust",
        "dir": "lastdb_app_client/src",
        "hand": {"framing.rs", "http.rs", "lib.rs"},
        "version": CLIENT_TOML,
    },
]


def committed(directory):
    listed = subprocess.run(["git", "ls-files", "--", directory], cwd=ROOT, capture_output=True,
                            text=True, check=True)
    return [Path(line) for line in listed.stdout.splitlines() if line]


def hand_written_errors(sdk):
    errors = []
    for path in committed(sdk["dir"]):
        if path.relative_to(sdk["dir"]).as_posix() not in sdk["hand"]:
            errors.append(f"{sdk['name']}: {path} is committed; only " + ", ".join(sorted(sdk["hand"]))
                          + " may be (the client is generated at build time)")
    return errors


def method_errors(wanted):
    errors = []
    for index, label in ((0, "TypeScript"), (1, "Rust")):
        names = [pair[index] for pair in wanted]
        for name in sorted({n for n in names if names.count(n) > 1}):
            errors.append(f"{label}: two methods are named {name}")
    for ts, rust in wanted:
        if ts.lower() != rust.replace("_", ""):
            errors.append(f"the TypeScript method {ts} and the Rust method {rust} differ")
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
        path = sdk["version"]
        version = package_version(path, (ROOT / path).read_text())
        if version is None:
            raise SystemExit(f"sdk-interface: {path} has no version")
        sdk_versions[sdk["name"]] = version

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
    errors = version_errors() + method_errors(wanted)
    for sdk in SDKS:
        errors += hand_written_errors(sdk)
    if errors:
        for error in errors:
            print(f"sdk-interface: FAIL {error}", file=sys.stderr)
        return 1
    print(f"sdk-interface: OK {len(wanted)} methods in {len(SDKS)} SDKs: "
          + ", ".join(sdk["name"] for sdk in SDKS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
