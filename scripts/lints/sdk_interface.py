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
    scaffold pins differ from the published starter baseline or run ahead of the workspace SDK;
  * the starter or its baseline declares a different app API from the OpenAPI snapshot.
"""

import argparse
import json
import re
import subprocess
import tomllib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "ci"))
import sdk_model  # noqa: E402

CLIENT_TOML = "lastdb_app_client/Cargo.toml"
NPM_PACKAGE = "lastdb_app_sdk/package.json"


def package_version(path, text):
    if text is None:
        return None
    package = json.loads(text) if path == NPM_PACKAGE else tomllib.loads(text).get("package", {})
    version = package.get("version")
    return version if isinstance(version, str) else None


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


def version_errors(app_api_version):
    """Workspace SDKs share one SemVer; app scaffolds share one pin <= the SDK version."""
    sdk_versions = {}
    for sdk in SDKS:
        path = sdk["version"]
        version = package_version(path, (ROOT / path).read_text())
        if version is None:
            raise SystemExit(f"sdk-interface: {path} has no version")
        sdk_versions[sdk["name"]] = version

    baseline = json.loads((ROOT / "contracts/sdk-baseline.json").read_text())
    pin = baseline.get("starter_sdk_version")
    if not isinstance(pin, str) or type(baseline.get("app_api_version")) is not int:
        raise SystemExit("sdk-interface: expected starter_sdk_version and app_api_version in sdk-baseline.json")
    scaffold_versions = {"contracts/sdk-baseline.json": pin}
    for label, path, pattern in SCAFFOLD_VERSIONS:
        match = re.search(pattern, (ROOT / path).read_text(), re.M)
        if match is None:
            raise SystemExit(f"sdk-interface: {path} has no SDK version pin")
        scaffold_versions[label] = match[1]

    errors = []
    starter = (ROOT / "scripts/dev/scaffold.py").read_text()
    declared = re.findall(r"^STARTER_APP_API_VERSION\s*=\s*(\d+)\s*$", starter, re.M)
    if baseline["app_api_version"] != app_api_version or declared != [str(app_api_version)]:
        errors.append(f"contracts/sdk-baseline.json and scripts/dev/scaffold.py must target App API {app_api_version}")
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
        errors.extend(consumer_pin_errors(scaffold_ver))
        if next(iter(parsed_scaffolds.values())) > next(iter(parsed_sdks.values())):
            errors.append(
                f"app scaffold SDK version pin ({scaffold_ver}) is ahead of workspace SDKs ({sdk_ver})"
            )
    return errors


def consumer_pin_errors(version):
    """Published pins in the developer journey follow the starter, independently of main."""
    errors = []
    for path, patterns in {
        "docs/develop-app.md": ("npm", "rust"),
        "docs/runbooks/app-sdk-release.md": ("npm", "rust"),
        "lastdb_app_sdk/README.md": ("npm",),
        "lastdb_app_client/src/lib.rs": ("rust",),
    }.items():
        text = (ROOT / path).read_text()
        for language in patterns:
            pattern = (r"bun add --exact @lastdb/app-sdk@(\d+\.\d+\.\d+)" if language == "npm"
                       else r'lastdb_app_client = "=(\d+\.\d+\.\d+)"')
            if set(re.findall(pattern, text)) != {version}:
                errors.append(f"{path}: expected the starter {language} pin {version}")
    for path in (ROOT / "examples").glob("*/package.json"):
        pin = json.loads(path.read_text()).get("dependencies", {}).get("@lastdb/app-sdk")
        if pin is None:
            continue
        lock = path.with_name("bun.lock")
        text = lock.read_text() if lock.is_file() else ""
        root_pin = re.findall(r'"@lastdb/app-sdk"\s*:\s*"([^"]+)"', text)
        resolved = re.findall(r'"@lastdb/app-sdk"\s*:\s*\[\s*"@lastdb/app-sdk@([^"]+)"', text)
        if pin != version or root_pin != [version] or resolved != [version]:
            errors.append(f"{path}: pin the starter SDK {version} and refresh bun.lock")
    return errors


def rust_source(messages):
    """Use Cargo's exact OUT_DIR, including on a cache hit."""
    outputs = set()
    for line in messages.read_text().splitlines():
        item = json.loads(line)
        if item["reason"] == "build-script-executed" and "lastdb_app_client" in item["package_id"]:
            outputs.add(Path(item["out_dir"]) / "generated.rs")
    if len(outputs) != 1:
        raise SystemExit(f"sdk-interface: expected one Rust client output, got {outputs}")
    return outputs.pop().read_text()


def emitted_errors(model, source, rust):
    """Compare public methods on each emitted implementation to the owning document."""
    if rust:
        impls = ("impl<const OWNER: bool> SocketClient<OWNER>", "impl SocketClient<true>")
        aliases = ("pub type AppClient = SocketClient<false>;", "pub type OwnerClient = SocketClient<true>;")
        helpers = ({"connect", "at", "with_app_id", "with_timeout", "with_retry", "socket", "app_id", "check_version", "update"},
                   {"check_owner_version"})
        pattern = r"^    pub fn (\w+)\([^\n]*\{\n(.*?)^    \}$"
        guard = "self.check_owner_version(options)?;"
        language, key = "Rust", "rust_name"
    else:
        impls = ("export class AppClient", "export class LastDbClient extends AppClient")
        aliases = ("export { LastDbClient as OwnerClient };",)
        helpers = ({"constructor", "withAppId", "checkVersion", "update"}, {"constructor", "withAppId", "checkOwnerVersion"})
        pattern = r"^  (?:override )?(?:async )?(\w+)\([^\n]*\{\n(.*?)^  \}$"
        guard = "await this.checkOwnerVersion(options);"
        language, key = "TypeScript", "ts_name"
    errors = [f"{language}: missing {alias}" for alias in aliases if alias not in source]
    for surface, impl, extra in zip(("app", "owner"), impls, helpers):
        blocks = re.findall(r"^" + re.escape(impl) + r" \{\n(.*?)^\}", source, re.M | re.S)
        if len(blocks) != 1:
            errors.append(f"{language}: expected one {impl}")
            continue
        methods = re.findall(pattern, blocks[0], re.M | re.S)
        actual = dict(methods)
        expected = {method[key]: op["id"] for op in model["operations"] if op["surface"] == surface
                    for method in [op, *op["actions"]]}
        diff = (set(expected) | extra) ^ actual.keys()
        if diff or len(methods) != len(actual):
            errors.append(f"{language} {surface}: duplicate or unexpected/missing methods {sorted(diff)}")
        for name, operation in expected.items():
            protected = surface == "owner" and operation not in ("version", "health")
            if protected != actual.get(name, "").lstrip().startswith(guard):
                errors.append(f"{language} {surface}: wrong owner version guard on {name}")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--emitted", nargs=2, type=Path, metavar=("TS_CLIENT", "CARGO_MESSAGES"))
    args = parser.parse_args()
    model = sdk_model.build(*sdk_model.load())
    wanted = sdk_model.method_names(model)
    errors = version_errors(model["app_api_version"]) + method_errors(wanted)
    if args.emitted:
        ts, messages = args.emitted
        errors.extend(emitted_errors(model, ts.read_text(), False))
        errors.extend(emitted_errors(model, rust_source(messages), True))
    for sdk in SDKS:
        errors += hand_written_errors(sdk)
    if errors:
        for error in errors:
            print(f"sdk-interface: FAIL {error}", file=sys.stderr)
        return 1
    mode = "emitted" if args.emitted else "expected"
    print(f"sdk-interface: OK {len(wanted)} {mode} methods in {len(SDKS)} SDKs: "
          + ", ".join(sdk["name"] for sdk in SDKS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
